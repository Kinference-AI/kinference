//! One `Watch` stream: its config updates, its block events and its
//! worker load.
//!
//! A stream sends a worker's cached blocks as one dump and then as the
//! worker's events. The dump names the sequence number that it reflects,
//! and the stream sends only events above that number, so the data plane
//! misses no event and applies none twice.
//!
//! A worker whose events overflow the stream's queue gets a new dump on the
//! open stream. The stream sends no event while a dump has chunks left, so
//! the data plane never sees an event of a worker in the middle of that
//! worker's dump.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use dynamo_kv_router::indexer::KvRouterError;
use dynamo_kv_router::protocols::{KvCacheEventData, RouterEvent};
use kinference_configstream_proto::v1 as pb;
use kinference_fleet_state::blocks::{BlockEvent, BlockSink, BlockSinks, WorkerDump};
use kinference_fleet_state::pool::PoolRegistry;
use kinference_policy::PoolKey;
use parking_lot::Mutex;
use prometheus::{IntCounterVec, Opts, Registry};
use prost::Message;
use tokio::sync::{Notify, broadcast, mpsc};
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;
use tonic::Status;

use super::load::{LoadSource, StreamLoad};

/// Events that one stream holds between two batches. A full queue costs
/// the worker of the next event a dump.
const BLOCK_QUEUE_CAPACITY: usize = 8192;
const BLOCK_BATCH_INTERVAL: Duration = Duration::from_millis(50);
/// The encoded size at which a dump chunk or a batch of events closes.
const CHUNK_BYTES: usize = 1 << 20;

/// Where the streams read block events from.
#[derive(Clone)]
pub struct BlockSource {
    pools: Arc<PoolRegistry>,
    sinks: BlockSinks,
    dumps: IntCounterVec,
    queue_capacity: usize,
    chunk_bytes: usize,
}

impl BlockSource {
    /// Registers `kinference_block_dumps_total` in `registry`.
    pub fn new(pools: Arc<PoolRegistry>, sinks: BlockSinks, registry: &Registry) -> Self {
        let source = Self::unregistered(pools, sinks);
        registry
            .register(Box::new(source.dumps.clone()))
            .expect("kinference_block_dumps_total registers once");
        source
    }

    fn unregistered(pools: Arc<PoolRegistry>, sinks: BlockSinks) -> Self {
        let dumps = IntCounterVec::new(
            Opts::new(
                "kinference_block_dumps_total",
                "Dumps of a worker's cached blocks that the config stream sent to a \
                 gatewayd, by reason: connect, new_worker, or overflow when the \
                 stream's event queue was full",
            ),
            &["reason"],
        )
        .expect("valid metric");
        Self {
            pools,
            sinks,
            dumps,
            queue_capacity: BLOCK_QUEUE_CAPACITY,
            chunk_bytes: CHUNK_BYTES,
        }
    }

    #[cfg(test)]
    pub(super) fn with_limits(mut self, queue_capacity: usize, chunk_bytes: usize) -> Self {
        self.queue_capacity = queue_capacity;
        self.chunk_bytes = chunk_bytes;
        self
    }

    #[cfg(test)]
    pub(super) fn dumps(&self, reason: &str) -> u64 {
        self.dumps.with_label_values(&[reason]).get()
    }
}

/// A source without a pool, for a server that sends no blocks.
impl Default for BlockSource {
    fn default() -> Self {
        Self::unregistered(PoolRegistry::new(), BlockSinks::default())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DumpReason {
    Connect,
    NewWorker,
    Overflow,
}

impl DumpReason {
    fn label(self) -> &'static str {
        match self {
            Self::Connect => "connect",
            Self::NewWorker => "new_worker",
            Self::Overflow => "overflow",
        }
    }
}

/// The sink of one stream. The feeds offer every worker's events, and the
/// sink keeps the events of the workers that the stream has dumped.
struct StreamSink {
    tx: mpsc::Sender<BlockEvent>,
    state: Mutex<SinkState>,
    /// Wakes the stream's task when `needs_dump` gains a worker.
    wake: Notify,
}

#[derive(Default)]
struct SinkState {
    /// Workers whose events the stream forwards.
    live: HashSet<u64>,
    /// Workers that the stream dumps next.
    needs_dump: HashMap<u64, DumpReason>,
}

impl StreamSink {
    fn need_dump(&self, worker: u64, reason: DumpReason) {
        let mut state = self.state.lock();
        state.live.remove(&worker);
        state.needs_dump.insert(worker, reason);
        self.wake.notify_one();
    }

    fn forget(&self, worker: u64) {
        let mut state = self.state.lock();
        state.live.remove(&worker);
        state.needs_dump.remove(&worker);
    }

    /// Marks each waiting worker live. An event between this call and the
    /// dump has a number at or below the dump's number, and the stream
    /// drops it.
    fn start_dumps(&self) -> HashMap<u64, DumpReason> {
        let mut state = self.state.lock();
        let needs = std::mem::take(&mut state.needs_dump);
        state.live.extend(needs.keys());
        needs
    }
}

impl BlockSink for StreamSink {
    fn offer(&self, event: &BlockEvent) {
        let worker = event.event.worker_id;
        let mut state = self.state.lock();
        // The next dump of a worker that is not live holds this event.
        if !state.live.contains(&worker) {
            return;
        }
        if self.tx.try_send(event.clone()).is_err() {
            state.live.remove(&worker);
            state.needs_dump.insert(worker, DumpReason::Overflow);
            self.wake.notify_one();
        }
    }
}

/// One stream's config updates, block events and worker load.
pub(super) struct BlockStream {
    source: BlockSource,
    load: StreamLoad,
    sink: Arc<StreamSink>,
    events: mpsc::Receiver<BlockEvent>,
    /// The worker set of each worker that the stream has sent.
    workers: HashMap<u64, PoolKey>,
    /// The last sequence number that the stream sent for each worker. A
    /// worker has no entry before its first dump.
    sent: HashMap<u64, u64>,
    /// Dump chunks that the stream has not sent yet.
    chunks: VecDeque<pb::BlockBatch>,
}

impl BlockStream {
    /// `bootstrap` is the stream's first update. Each worker in it gets a
    /// dump and its stored load after it.
    pub(super) fn new(source: BlockSource, load: LoadSource, bootstrap: &pb::ConfigUpdate) -> Self {
        let (tx, events) = mpsc::channel(source.queue_capacity);
        let sink = Arc::new(StreamSink {
            tx,
            state: Mutex::default(),
            wake: Notify::new(),
        });
        let as_sink: Arc<dyn BlockSink> = sink.clone();
        source.sinks.add(&as_sink);
        let mut stream = Self {
            source,
            load: StreamLoad::new(load),
            sink,
            events,
            workers: HashMap::new(),
            sent: HashMap::new(),
            chunks: VecDeque::new(),
        };
        stream.observe(bootstrap, DumpReason::Connect);
        stream
    }

    /// Forwards updates, dumps and events until the client leaves or
    /// `cancel` fires.
    ///
    /// Each update is relative to what the data plane already holds. A
    /// stream that lagged has therefore lost state, and the stream closes
    /// with `data_loss` so that the data plane reconnects for a full sync.
    pub(super) async fn run(
        mut self,
        mut rx: broadcast::Receiver<pb::ConfigUpdate>,
        tx: mpsc::Sender<Result<pb::ConfigUpdate, Status>>,
        gateway: String,
        cancel: CancellationToken,
    ) {
        let mut tick = tokio::time::interval(BLOCK_BATCH_INTERVAL);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut load_tick = tokio::time::interval(self.load.interval());
        load_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let sink = self.sink.clone();
        loop {
            tokio::select! {
                biased;
                () = cancel.cancelled() => return,
                received = rx.recv() => match received {
                    Ok(update) => {
                        self.observe(&update, DumpReason::NewWorker);
                        if tx.send(Ok(update)).await.is_err() {
                            return;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(missed)) => {
                        tracing::warn!(%gateway, missed, "data plane lagged");
                        let _ = tx
                            .send(Err(Status::data_loss(format!(
                                "missed {missed} updates; reconnect to re-bootstrap"
                            ))))
                            .await;
                        return;
                    }
                    Err(broadcast::error::RecvError::Closed) => return,
                },
                // Before the chunks, so that a long dump does not hold the
                // load back.
                _ = load_tick.tick() => {
                    if let Some(update) = self.load.take(&self.workers)
                        && tx.send(Ok(update)).await.is_err()
                    {
                        return;
                    }
                }
                permit = tx.reserve(), if !self.chunks.is_empty() => {
                    let Ok(permit) = permit else { return };
                    let chunk = self.chunks.pop_front().expect("checked by the guard");
                    permit.send(Ok(blocks_update(vec![chunk])));
                }
                // A new dump waits for the last chunk of the one before it,
                // so the chunks of two dumps of one worker never mix.
                () = sink.wake.notified(), if self.chunks.is_empty() => {
                    if let Err(err) = self.dump().await {
                        let _ = tx
                            .send(Err(Status::internal(format!("block dump failed: {err}"))))
                            .await;
                        return;
                    }
                }
                _ = tick.tick(), if self.chunks.is_empty() => {
                    if !self.forward_events(&tx).await {
                        return;
                    }
                }
            }
        }
    }

    /// Follows the workers of `update`. A worker that the stream has not
    /// sent under its worker set needs a dump and its stored load.
    fn observe(&mut self, update: &pb::ConfigUpdate, reason: DumpReason) {
        for upsert in &update.upserts {
            let Some(pb::upsert::Body::Worker(worker)) = &upsert.body else {
                continue;
            };
            let Some(set) = &worker.worker_set else {
                continue;
            };
            let key = PoolKey {
                namespace: set.namespace.clone(),
                name: set.name.clone(),
            };
            if self.workers.get(&worker.worker_id) == Some(&key) {
                continue;
            }
            self.workers.insert(worker.worker_id, key);
            self.sent.remove(&worker.worker_id);
            self.sink.need_dump(worker.worker_id, reason);
            self.load.seed(worker.worker_id);
        }
        for remove in &update.removes {
            let Some(pb::remove::Key::Worker(worker)) = &remove.key else {
                continue;
            };
            let id = worker.worker_id;
            self.workers.remove(&id);
            self.sent.remove(&id);
            self.sink.forget(id);
            self.load.forget(id);
            self.chunks.retain(|chunk| chunk.worker_id != id);
        }
    }

    /// Dumps each waiting worker and queues the chunks. One dump of a pool
    /// serves every waiting worker of that pool.
    async fn dump(&mut self) -> Result<(), KvRouterError> {
        let mut by_set: HashMap<&PoolKey, Vec<u64>> = HashMap::new();
        for (worker, reason) in self.sink.start_dumps() {
            // A worker without an entry left the stream after it asked.
            let Some(key) = self.workers.get(&worker) else {
                self.sink.forget(worker);
                continue;
            };
            self.source.dumps.with_label_values(&[reason.label()]).inc();
            by_set.entry(key).or_default().push(worker);
        }
        let pools = self.source.pools.snapshot();
        let mut dumps: Vec<(u64, WorkerDump)> = Vec::new();
        for (key, workers) in by_set {
            // A worker set without a pool has left the fleet, and the
            // removal of its workers follows on the stream.
            let mut dump = match pools.iter().find(|pool| &pool.key == key) {
                Some(pool) => pool.blocks.dump().await?,
                None => HashMap::new(),
            };
            for worker in workers {
                dumps.push((worker, dump.remove(&worker).unwrap_or_default()));
            }
        }
        for (worker, dump) in dumps {
            self.queue_dump(worker, &dump);
        }
        Ok(())
    }

    /// Queues the dump as chunks of at most `chunk_bytes`. The last chunk
    /// names the dump's sequence number.
    fn queue_dump(&mut self, worker_id: u64, dump: &WorkerDump) {
        let mut chunk = dump_chunk(worker_id);
        let mut bytes = 0;
        for event in &dump.events {
            let event = block_event(0, event);
            let len = event.encoded_len();
            if bytes + len > self.source.chunk_bytes && !chunk.events.is_empty() {
                let full = std::mem::replace(&mut chunk, dump_chunk(worker_id));
                self.chunks.push_back(full);
                bytes = 0;
            }
            bytes += len;
            chunk.events.push(event);
        }
        chunk.dump_end_seq = Some(dump.seq);
        self.chunks.push_back(chunk);
        self.sent.insert(worker_id, dump.seq);
    }

    /// Sends the queued events, one batch for each worker in an update.
    /// Drops an event that a dump already reflects. False when the client
    /// has left.
    async fn forward_events(
        &mut self,
        tx: &mpsc::Sender<Result<pb::ConfigUpdate, Status>>,
    ) -> bool {
        loop {
            let mut batches: Vec<pb::BlockBatch> = Vec::new();
            let mut index: HashMap<u64, usize> = HashMap::new();
            let mut bytes = 0;
            let mut drained = false;
            while bytes < self.source.chunk_bytes {
                let Ok(event) = self.events.try_recv() else {
                    drained = true;
                    break;
                };
                let worker = event.event.worker_id;
                let Some(sent) = self.sent.get_mut(&worker) else {
                    continue;
                };
                if event.seq <= *sent {
                    continue;
                }
                debug_assert_eq!(event.seq, *sent + 1, "a worker's events are in order");
                *sent = event.seq;
                let event = block_event(event.seq, &event.event);
                bytes += event.encoded_len();
                let at = *index.entry(worker).or_insert_with(|| {
                    batches.push(pb::BlockBatch {
                        worker_id: worker,
                        events: Vec::new(),
                        dump: false,
                        dump_end_seq: None,
                    });
                    batches.len() - 1
                });
                batches[at].events.push(event);
            }
            if !batches.is_empty() && tx.send(Ok(blocks_update(batches))).await.is_err() {
                return false;
            }
            if drained {
                return true;
            }
        }
    }
}

fn dump_chunk(worker_id: u64) -> pb::BlockBatch {
    pb::BlockBatch {
        worker_id,
        events: Vec::new(),
        dump: true,
        dump_end_seq: None,
    }
}

fn blocks_update(block_batches: Vec<pb::BlockBatch>) -> pb::ConfigUpdate {
    pb::ConfigUpdate {
        upserts: Vec::new(),
        removes: Vec::new(),
        sync_complete: false,
        block_batches,
    }
}

fn block_event(seq: u64, event: &RouterEvent) -> pb::BlockEvent {
    let kind = match &event.event.data {
        KvCacheEventData::Stored(stored) => pb::block_event::Kind::Stored(pb::BlocksStored {
            parent_hash: stored.parent_hash.map(|hash| hash.0),
            start_position: stored.start_position,
            blocks: stored
                .blocks
                .iter()
                .map(|block| pb::StoredBlock {
                    block_hash: block.block_hash.0,
                    tokens_hash: block.tokens_hash.0,
                })
                .collect(),
        }),
        KvCacheEventData::Removed(removed) => pb::block_event::Kind::Removed(pb::BlocksRemoved {
            block_hashes: removed.block_hashes.iter().map(|hash| hash.0).collect(),
        }),
        KvCacheEventData::Cleared => pb::block_event::Kind::Cleared(pb::BlocksCleared {}),
    };
    pb::BlockEvent {
        seq,
        dp_rank: event.event.dp_rank,
        kind: Some(kind),
    }
}

#[cfg(test)]
mod tests;

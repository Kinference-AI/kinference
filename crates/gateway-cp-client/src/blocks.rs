//! Applies the stream's block batches to the indexes of the store's pools.
//!
//! A worker's blocks arrive as one dump in chunks, and then as events
//! numbered in the worker's sequence. The applier holds the chunks until
//! the chunk with the end mark, and then replaces the worker's blocks. An
//! event that is not the worker's next one is a gap, and the session ends
//! so that the next one starts from new dumps.
//!
//! The applier writes each pool's index and never takes the store's lock
//! for an event.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use dynamo_kv_router::indexer::KvIndexerInterface;
use dynamo_kv_router::protocols::{
    ExternalSequenceBlockHash, KvCacheEvent, KvCacheEventData, KvCacheRemoveData, KvCacheStoreData,
    KvCacheStoredBlockData, LocalBlockHash, RouterEvent,
};
use gateway_state::Store;
use kinference_configstream_proto::v1 as pb;
use kinference_fleet_state::pool::Pool;

use crate::error::Error;

/// `run` owns one applier for all sessions, so a worker keeps its blocks
/// across a reconnect until the new session's dump replaces them.
#[derive(Default)]
pub(crate) struct BlockApplier {
    workers: HashMap<u64, WorkerBlocks>,
}

#[derive(Default)]
struct WorkerBlocks {
    /// The pool whose index holds the worker's blocks.
    pool: Option<Arc<Pool>>,
    /// `None` from the start of a session until the worker's dump ends.
    next_seq: Option<u64>,
    /// The chunks of the dump in progress.
    pending: Vec<RouterEvent>,
    /// The ranks that hold blocks in the pool's index.
    ranks: HashSet<u32>,
}

impl BlockApplier {
    /// Forgets every sequence number and every dump in progress. The
    /// indexes keep their blocks.
    pub(crate) fn session_started(&mut self) {
        for worker in self.workers.values_mut() {
            worker.next_seq = None;
            worker.pending.clear();
        }
    }

    /// Removes the blocks of a worker that left the store.
    pub(crate) async fn worker_removed(&mut self, worker_id: u64) {
        let Some(worker) = self.workers.remove(&worker_id) else {
            return;
        };
        if let Some(pool) = worker.pool {
            remove_blocks(&pool, worker_id).await;
        }
    }

    /// Removes the blocks of each worker that the store no longer holds.
    /// The caller runs it after `Store::retain`.
    pub(crate) async fn retain(&mut self, store: &Store) {
        let held: HashSet<u64> = store.read().registered_worker_ids().collect();
        let gone: Vec<u64> = self
            .workers
            .keys()
            .filter(|id| !held.contains(id))
            .copied()
            .collect();
        for worker_id in gone {
            self.worker_removed(worker_id).await;
        }
    }

    /// # Errors
    /// [`Error::BlockGap`] when an event is not the worker's next one, and
    /// [`Error::MissingField`] for an event without a kind.
    pub(crate) async fn apply(
        &mut self,
        store: &Store,
        batch: pb::BlockBatch,
    ) -> Result<(), Error> {
        let worker_id = batch.worker_id;
        let events = batch
            .events
            .into_iter()
            .map(|event| router_event(worker_id, event))
            .collect::<Result<Vec<_>, _>>()?;

        if !batch.dump {
            return self.apply_events(worker_id, events).await;
        }
        let worker = self.workers.entry(worker_id).or_default();
        worker.pending.extend(events);
        let Some(seq) = batch.dump_end_seq else {
            return Ok(());
        };
        let Some(pool) = pool_of(store, worker_id) else {
            tracing::debug!(worker_id, "block dump for an unknown worker dropped");
            self.worker_removed(worker_id).await;
            return Ok(());
        };
        worker.replace(worker_id, pool, seq).await;
        Ok(())
    }

    async fn apply_events(
        &mut self,
        worker_id: u64,
        events: Vec<RouterEvent>,
    ) -> Result<(), Error> {
        let Some(worker) = self.workers.get_mut(&worker_id) else {
            tracing::debug!(worker_id, "block events for an unknown worker dropped");
            return Ok(());
        };
        let (Some(pool), Some(mut next)) = (worker.pool.clone(), worker.next_seq) else {
            return Err(Error::BlockGap {
                worker_id,
                expected: None,
                got: events.first().map_or(0, |event| event.event.event_id),
            });
        };
        let mut endpoint = Endpoint::new(&pool, worker_id);
        for event in events {
            let seq = event.event.event_id;
            if seq != next {
                // The index is behind from here on. The next session's
                // dump replaces the worker's blocks.
                worker.next_seq = None;
                return Err(Error::BlockGap {
                    worker_id,
                    expected: Some(next),
                    got: seq,
                });
            }
            if matches!(event.event.data, KvCacheEventData::Stored(_)) {
                worker.ranks.insert(event.event.dp_rank);
            }
            endpoint.note_stored(&event);
            pool.indexer.apply_event(event).await;
            next += 1;
            worker.next_seq = Some(next);
        }
        Ok(())
    }
}

impl WorkerBlocks {
    /// Replaces the worker's blocks in `pool` with the pending dump, which
    /// reflects the worker's events up to `seq`.
    async fn replace(&mut self, worker_id: u64, pool: Arc<Pool>, seq: u64) {
        if let Some(old) = self.pool.take()
            && !Arc::ptr_eq(&old, &pool)
        {
            remove_blocks(&old, worker_id).await;
            self.ranks.clear();
        }
        // A cleared event queues behind the worker's earlier events.
        // `remove_worker` would overtake them.
        for dp_rank in self.ranks.drain() {
            let cleared = KvCacheEvent {
                event_id: 0,
                data: KvCacheEventData::Cleared,
                dp_rank,
            };
            pool.indexer
                .apply_event(RouterEvent::new(worker_id, cleared))
                .await;
        }
        let mut endpoint = Endpoint::new(&pool, worker_id);
        for event in self.pending.drain(..) {
            self.ranks.insert(event.event.dp_rank);
            endpoint.note_stored(&event);
            pool.indexer.apply_event(event).await;
        }
        self.pool = Some(pool);
        self.next_seq = Some(seq + 1);
    }
}

/// Tells the pool's prefix tracker which blocks a worker stored, so that a
/// dispatched prefix stops counting once the index holds its blocks.
struct Endpoint<'a> {
    pool: &'a Pool,
    worker_id: u64,
    /// The worker's address, which names it in the tracker. Looked up at
    /// the first stored event.
    addr: Option<Option<String>>,
}

impl<'a> Endpoint<'a> {
    fn new(pool: &'a Pool, worker_id: u64) -> Self {
        Self {
            pool,
            worker_id,
            addr: None,
        }
    }

    fn note_stored(&mut self, event: &RouterEvent) {
        let KvCacheEventData::Stored(stored) = &event.event.data else {
            return;
        };
        let addr = self.addr.get_or_insert_with(|| {
            self.pool
                .registry
                .lookup(self.worker_id)
                .map(|entry| entry.score_addr)
        });
        if let Some(addr) = addr {
            // The tracker holds hashes of the tokens, not the engine's hashes.
            let hashes: Vec<u64> = stored.blocks.iter().map(|b| b.tokens_hash.0).collect();
            self.pool.inflight_prefixes.on_stored(addr, &hashes);
        }
    }
}

/// The pool whose registry holds the worker.
fn pool_of(store: &Store, worker_id: u64) -> Option<Arc<Pool>> {
    let pools = store.fleet().handles.pools.snapshot();
    pools
        .iter()
        .find(|pool| pool.registry.lookup(worker_id).is_some())
        .cloned()
}

/// `remove_worker` overtakes the events in the index's queue, so the queue
/// is flushed first. A failed flush means that the pool is shutting down.
async fn remove_blocks(pool: &Pool, worker_id: u64) {
    if pool.indexer.flush_and_wait().await.is_ok() {
        pool.indexer.remove_worker(worker_id).await;
    }
}

/// The event's number in the worker's sequence becomes its `event_id`.
fn router_event(worker_id: u64, event: pb::BlockEvent) -> Result<RouterEvent, Error> {
    let data = match event.kind.ok_or(Error::MissingField("BlockEvent.kind"))? {
        pb::block_event::Kind::Stored(stored) => KvCacheEventData::Stored(KvCacheStoreData {
            parent_hash: stored.parent_hash.map(ExternalSequenceBlockHash),
            start_position: stored.start_position,
            blocks: stored
                .blocks
                .into_iter()
                .map(|block| KvCacheStoredBlockData {
                    block_hash: ExternalSequenceBlockHash(block.block_hash),
                    tokens_hash: LocalBlockHash(block.tokens_hash),
                    mm_extra_info: None,
                })
                .collect(),
        }),
        pb::block_event::Kind::Removed(removed) => KvCacheEventData::Removed(KvCacheRemoveData {
            block_hashes: removed
                .block_hashes
                .into_iter()
                .map(ExternalSequenceBlockHash)
                .collect(),
        }),
        pb::block_event::Kind::Cleared(pb::BlocksCleared {}) => KvCacheEventData::Cleared,
    };
    Ok(RouterEvent::new(
        worker_id,
        KvCacheEvent {
            event_id: event.seq,
            data,
            dp_rank: event.dp_rank,
        },
    ))
}

#[cfg(test)]
mod tests;

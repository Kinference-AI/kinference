//! `BlockFeed`: the writer of one pool's index of cached blocks.
//!
//! The feed numbers each event in its worker's sequence and offers the
//! event to the fleet's [`BlockSinks`]. A dump names, for each worker, the
//! sequence number that the dumped blocks reflect, so a sink can continue
//! from a dump with the worker's next event.
//!
//! One task applies the events of one worker. Two tasks that apply events
//! of the same worker can number them in a different order than the index
//! takes them.

use std::collections::HashMap;
use std::sync::{Arc, RwLock, Weak};

use dashmap::DashMap;
use dynamo_kv_router::indexer::{KvIndexer, KvIndexerInterface, KvRouterError};
use dynamo_kv_router::protocols::RouterEvent;

use crate::sync::{read, write};

/// One event that the index has taken, with its number in the worker's
/// sequence. The worker id and the rank are in `event`.
#[derive(Debug, Clone)]
pub struct BlockEvent {
    /// Starts at 1 for each worker.
    pub seq: u64,
    pub event: RouterEvent,
}

/// A reader of every pool's block events.
pub trait BlockSink: Send + Sync {
    /// Runs on the task that applies the event, in the order of the
    /// worker's sequence. Must not block.
    fn offer(&self, event: &BlockEvent);
}

/// The sinks of the whole fleet. Clones share the list.
#[derive(Clone, Default)]
pub struct BlockSinks(Arc<RwLock<Vec<Weak<dyn BlockSink>>>>);

impl BlockSinks {
    /// The sink receives events until its last `Arc` drops.
    pub fn add(&self, sink: &Arc<dyn BlockSink>) {
        let mut sinks = write(&self.0);
        sinks.retain(|s| s.strong_count() > 0);
        sinks.push(Arc::downgrade(sink));
    }

    fn is_empty(&self) -> bool {
        read(&self.0).is_empty()
    }

    fn offer(&self, event: &BlockEvent) {
        for sink in read(&self.0).iter().filter_map(Weak::upgrade) {
            sink.offer(event);
        }
    }
}

/// A worker's blocks as stored events, parents before children.
#[derive(Debug, Default)]
pub struct WorkerDump {
    /// The last event that `events` reflects. Zero before the worker's
    /// first event.
    pub seq: u64,
    pub events: Vec<RouterEvent>,
}

pub struct BlockFeed {
    indexer: Arc<KvIndexer>,
    /// The last number of each worker's sequence.
    seqs: DashMap<u64, u64>,
    /// `apply` holds it shared and `dump` holds it exclusive, so no event
    /// reaches the index between a dump's numbers and its blocks.
    gate: tokio::sync::RwLock<()>,
    sinks: BlockSinks,
}

impl BlockFeed {
    pub fn new(indexer: Arc<KvIndexer>, sinks: BlockSinks) -> Self {
        Self {
            indexer,
            seqs: DashMap::new(),
            gate: tokio::sync::RwLock::new(()),
            sinks,
        }
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn indexer(&self) -> &Arc<KvIndexer> {
        &self.indexer
    }

    /// Sends the event to the index, numbers it and offers it to the sinks.
    ///
    /// Panics once the pool's token is cancelled, as
    /// `KvIndexer::apply_event` does.
    pub async fn apply(&self, event: RouterEvent) {
        let _gate = self.gate.read().await;
        let worker_id = event.worker_id;
        // A sink added after this check takes a dump first, and the dump
        // waits for the gate.
        let offered = (!self.sinks.is_empty()).then(|| event.clone());
        self.indexer.apply_event(event).await;
        // Numbered after the send, so every event at or below a worker's
        // number is in the index's queue.
        let seq = {
            let mut seq = self.seqs.entry(worker_id).or_insert(0);
            *seq += 1;
            *seq
        };
        if let Some(event) = offered {
            self.sinks.offer(&BlockEvent { seq, event });
        }
    }

    /// Every worker's blocks, with the sequence number that the blocks
    /// reflect. `apply` waits while a dump runs.
    pub async fn dump(&self) -> Result<HashMap<u64, WorkerDump>, KvRouterError> {
        let _gate = self.gate.write().await;
        // `dump_events` does not queue behind the events.
        self.indexer.flush_and_wait().await?;
        let events = self.indexer.dump_events().await?;

        let mut dump: HashMap<u64, WorkerDump> = self
            .seqs
            .iter()
            .map(|seq| {
                let dump = WorkerDump {
                    seq: *seq.value(),
                    events: Vec::new(),
                };
                (*seq.key(), dump)
            })
            .collect();
        for event in events {
            dump.entry(event.worker_id).or_default().events.push(event);
        }
        Ok(dump)
    }

    /// Removes the worker's blocks and its sequence. A worker that comes
    /// back under the same id starts at 1 again.
    ///
    /// Panics once the pool's token is cancelled, as
    /// `KvIndexer::remove_worker` does.
    pub async fn remove_worker(&self, worker_id: u64) {
        let _gate = self.gate.read().await;
        self.indexer.remove_worker(worker_id).await;
        self.seqs.remove(&worker_id);
    }
}

#[cfg(test)]
mod tests;

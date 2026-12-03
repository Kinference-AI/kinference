//! The blocks that each worker has offloaded from GPU memory.
//!
//! A worker with KV cache offloading keeps a copy of its blocks in a
//! slower storage tier, such as host memory, and reloads a block from
//! there when GPU memory no longer has it. The radix tree holds only the
//! blocks in GPU memory. This index holds the rest, so that scoring can
//! tell a prompt that a worker reloads from a prompt that it prefills.
//!
//! Each worker has its own indexes, one for each storage tier. Dynamo's
//! `LowerTierIndexer` keeps one engine hash for each position of a prefix,
//! so two workers can share one only when they give a block the same engine
//! hash. Kinference doesn't assume that the workers of a worker set agree
//! on engine hashes, and the radix tree doesn't need them to.

use dashmap::DashMap;
use dynamo_kv_router::indexer::LowerTierIndexers;

/// `LowerTierIndexers` reads its block size only where `KvIndexer` does, in
/// a lookup that Kinference never calls.
const INDEXER_BLOCK_SIZE: u32 = 16;

/// The threads that apply events to one storage tier's index. One thread
/// keeps a worker's events in the order that the worker sent them.
const INDEXER_THREADS: usize = 1;

/// One worker set's offload indexes, by worker.
#[derive(Default)]
pub struct OffloadIndexes {
    by_worker: DashMap<u64, LowerTierIndexers>,
}

impl OffloadIndexes {
    /// The worker's indexes. A tier's index and its thread exist once the
    /// worker has reported a block in that tier.
    pub fn for_worker(&self, worker_id_num: u64) -> LowerTierIndexers {
        self.by_worker
            .entry(worker_id_num)
            .or_insert_with(|| LowerTierIndexers::new(INDEXER_THREADS, INDEXER_BLOCK_SIZE))
            .clone()
    }

    /// Drop the worker's indexes. Their threads stop once the worker's
    /// ingest listener has stopped too.
    pub fn remove_worker(&self, worker_id_num: u64) {
        self.by_worker.remove(&worker_id_num);
    }

    /// The indexes of every worker that has reported an offloaded block.
    pub fn offloading_workers(&self) -> Vec<(u64, LowerTierIndexers)> {
        self.by_worker
            .iter()
            .filter(|entry| !entry.value().all().is_empty())
            .map(|entry| (*entry.key(), entry.value().clone()))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use dynamo_kv_router::protocols::StorageTier;

    /// A worker counts as offloading once one of its tiers has an index,
    /// and removing the worker drops its indexes.
    #[test]
    fn a_worker_is_offloading_once_a_tier_has_an_index() {
        let indexes = OffloadIndexes::default();
        let worker = indexes.for_worker(1);
        indexes.for_worker(2);
        assert!(indexes.offloading_workers().is_empty());

        worker.get_or_create(StorageTier::HostPinned);
        let offloading: Vec<u64> = indexes
            .offloading_workers()
            .into_iter()
            .map(|(id, _)| id)
            .collect();
        assert_eq!(offloading, vec![1]);
        // A second handle is the same worker's indexes.
        assert_eq!(indexes.for_worker(1).all().len(), 1);

        indexes.remove_worker(1);
        assert!(indexes.offloading_workers().is_empty());
        assert!(indexes.for_worker(1).all().is_empty());
    }
}

use std::sync::Mutex;

use dynamo_kv_router::indexer::KvIndexerMetrics;
use dynamo_kv_router::protocols::{
    ExternalSequenceBlockHash, KvCacheEvent, KvCacheEventData, KvCacheRemoveData, KvCacheStoreData,
    KvCacheStoredBlockData, LocalBlockHash,
};
use tokio_util::sync::CancellationToken;

use super::*;

fn feed(sinks: BlockSinks) -> Arc<BlockFeed> {
    let indexer = Arc::new(KvIndexer::new(
        CancellationToken::new(),
        16,
        Arc::new(KvIndexerMetrics::new_unregistered()),
    ));
    Arc::new(BlockFeed::new(indexer, sinks))
}

fn event(worker_id: u64, data: KvCacheEventData) -> RouterEvent {
    RouterEvent::new(
        worker_id,
        KvCacheEvent {
            event_id: 0,
            data,
            dp_rank: 0,
        },
    )
}

/// Block `n` of a worker's chain. Its parent is block `n - 1`.
fn stored(worker_id: u64, n: u64) -> RouterEvent {
    event(
        worker_id,
        KvCacheEventData::Stored(KvCacheStoreData {
            parent_hash: (n > 1).then(|| ExternalSequenceBlockHash(n - 1)),
            start_position: None,
            blocks: vec![KvCacheStoredBlockData {
                block_hash: ExternalSequenceBlockHash(n),
                tokens_hash: LocalBlockHash(n),
                mm_extra_info: None,
            }],
        }),
    )
}

fn removed(worker_id: u64, n: u64) -> RouterEvent {
    event(
        worker_id,
        KvCacheEventData::Removed(KvCacheRemoveData {
            block_hashes: vec![ExternalSequenceBlockHash(n)],
        }),
    )
}

fn blocks(dump: &WorkerDump) -> usize {
    dump.events
        .iter()
        .map(|e| match &e.event.data {
            KvCacheEventData::Stored(d) => d.blocks.len(),
            _ => 0,
        })
        .sum()
}

#[derive(Default)]
struct Recorder(Mutex<Vec<(u64, u64)>>);

impl BlockSink for Recorder {
    fn offer(&self, event: &BlockEvent) {
        self.0
            .lock()
            .unwrap()
            .push((event.event.worker_id, event.seq));
    }
}

/// Each worker's sequence starts at 1, and a sink sees every event once.
#[tokio::test]
async fn numbers_each_worker_from_one() {
    let sinks = BlockSinks::default();
    let recorder = Arc::new(Recorder::default());
    sinks.add(&(recorder.clone() as Arc<dyn BlockSink>));
    let feed = feed(sinks);

    feed.apply(stored(1, 1)).await;
    feed.apply(stored(2, 1)).await;
    feed.apply(stored(1, 2)).await;

    assert_eq!(*recorder.0.lock().unwrap(), vec![(1, 1), (2, 1), (1, 2)]);
}

/// A sink stops receiving events when its last `Arc` drops.
#[tokio::test]
async fn a_dropped_sink_receives_nothing() {
    let sinks = BlockSinks::default();
    let recorder = Arc::new(Recorder::default());
    let sink = recorder.clone() as Arc<dyn BlockSink>;
    sinks.add(&sink);
    let weak = Arc::downgrade(&recorder);
    drop((sink, recorder));
    assert!(weak.upgrade().is_none());

    feed(sinks).apply(stored(1, 1)).await;
}

/// A dump holds every event that `apply` returned for, with its number.
#[tokio::test]
async fn a_dump_reflects_every_applied_event() {
    let feed = feed(BlockSinks::default());
    for n in 1..=3 {
        feed.apply(stored(1, n)).await;
    }
    feed.apply(removed(1, 3)).await;
    feed.apply(stored(2, 1)).await;

    let dump = feed.dump().await.unwrap();
    assert_eq!(dump.len(), 2);
    assert_eq!((dump[&1].seq, blocks(&dump[&1])), (4, 2));
    assert_eq!((dump[&2].seq, blocks(&dump[&2])), (1, 1));
}

/// A dump lists a worker whose blocks are all gone, so that a sink can
/// replace the worker's blocks with none.
#[tokio::test]
async fn a_dump_lists_a_worker_without_blocks() {
    let feed = feed(BlockSinks::default());
    feed.apply(stored(1, 1)).await;
    feed.apply(event(1, KvCacheEventData::Cleared)).await;

    let dump = feed.dump().await.unwrap();
    assert_eq!((dump[&1].seq, blocks(&dump[&1])), (2, 0));
}

/// A dump that races `apply` holds exactly the blocks of the events up to
/// the dump's number. Each event stores one block, so the two are equal.
#[tokio::test]
async fn a_dump_during_applies_matches_its_number() {
    let feed = feed(BlockSinks::default());
    let writers: Vec<_> = [1u64, 2]
        .into_iter()
        .map(|worker| {
            let feed = feed.clone();
            tokio::spawn(async move {
                for n in 1..=2000 {
                    feed.apply(stored(worker, n)).await;
                    if n % 64 == 0 {
                        tokio::task::yield_now().await;
                    }
                }
            })
        })
        .collect();

    let mut partial = 0;
    while !writers.iter().all(tokio::task::JoinHandle::is_finished) {
        let dump = feed.dump().await.unwrap();
        for worker in dump.values() {
            assert_eq!(blocks(worker) as u64, worker.seq);
            partial += usize::from(worker.seq > 0 && worker.seq < 2000);
        }
        tokio::task::yield_now().await;
    }
    assert!(partial > 0, "no dump ran between two applies");

    let dump = feed.dump().await.unwrap();
    assert_eq!((dump[&1].seq, dump[&2].seq), (2000, 2000));
}

/// A removed worker leaves the dump, and its sequence starts again.
#[tokio::test]
async fn a_removed_worker_starts_again_at_one() {
    let sinks = BlockSinks::default();
    let recorder = Arc::new(Recorder::default());
    sinks.add(&(recorder.clone() as Arc<dyn BlockSink>));
    let feed = feed(sinks);

    feed.apply(stored(1, 1)).await;
    feed.apply(stored(1, 2)).await;
    // The index takes a removal ahead of queued events, so let it take the
    // two stored events first.
    feed.dump().await.unwrap();
    feed.remove_worker(1).await;
    assert!(!feed.dump().await.unwrap().contains_key(&1));

    feed.apply(stored(1, 1)).await;
    assert_eq!(recorder.0.lock().unwrap().last(), Some(&(1, 1)));
    let dump = feed.dump().await.unwrap();
    assert_eq!((dump[&1].seq, blocks(&dump[&1])), (1, 1));
}

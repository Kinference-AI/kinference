use super::*;
use crate::apply::apply_update;

fn set_key() -> pb::WorkerSetKey {
    pb::WorkerSetKey {
        namespace: Some("infra".into()),
        name: "h100".into(),
    }
}

fn config(upserts: Vec<pb::upsert::Body>) -> pb::ConfigUpdate {
    pb::ConfigUpdate {
        upserts: upserts
            .into_iter()
            .map(|body| pb::Upsert { body: Some(body) })
            .collect(),
        removes: Vec::new(),
        sync_complete: false,
        block_batches: Vec::new(),
    }
}

fn worker(id: u64) -> pb::upsert::Body {
    pb::upsert::Body::Worker(pb::WorkerUpsert {
        worker_id: id,
        worker_set: Some(set_key()),
        name: format!("infra/w-{id}"),
        score_addr: format!("10.0.0.{id}:8000"),
        ..Default::default()
    })
}

/// A store that holds one worker set and `workers`.
fn store(workers: &[u64]) -> Store {
    let store = Store::new();
    let mut upserts = vec![pb::upsert::Body::WorkerSet(pb::WorkerSetUpsert {
        key: Some(set_key()),
        name: "infra/h100".into(),
        predictor: Some(pb::Predictor::default()),
        picker: Some(pb::Picker::default()),
        tokenize_mode: pb::TokenizeMode::Render as i32,
        ..Default::default()
    })];
    upserts.extend(workers.iter().map(|id| worker(*id)));
    apply_update(&store, config(upserts)).unwrap();
    store
}

/// A stored event for block `n`, a chain of its own.
fn stored(seq: u64, n: u64) -> pb::BlockEvent {
    pb::BlockEvent {
        seq,
        dp_rank: 0,
        kind: Some(pb::block_event::Kind::Stored(pb::BlocksStored {
            parent_hash: None,
            start_position: None,
            blocks: vec![pb::StoredBlock {
                block_hash: n,
                tokens_hash: n,
            }],
        })),
    }
}

fn removed(seq: u64, n: u64) -> pb::BlockEvent {
    pb::BlockEvent {
        seq,
        dp_rank: 0,
        kind: Some(pb::block_event::Kind::Removed(pb::BlocksRemoved {
            block_hashes: vec![n],
        })),
    }
}

fn dump(worker_id: u64, blocks: &[u64], end: Option<u64>) -> pb::BlockBatch {
    pb::BlockBatch {
        worker_id,
        events: blocks.iter().map(|n| stored(0, *n)).collect(),
        dump: true,
        dump_end_seq: end,
    }
}

fn events(worker_id: u64, events: Vec<pb::BlockEvent>) -> pb::BlockBatch {
    pb::BlockBatch {
        worker_id,
        events,
        dump: false,
        dump_end_seq: None,
    }
}

/// The hashes of the worker's blocks in the store's one pool, sorted.
async fn blocks(store: &Store, worker_id: u64) -> Vec<u64> {
    let pools = store.fleet().handles.pools.snapshot();
    let pool = pools.iter().next().expect("one pool");
    pool.indexer.flush_and_wait().await.unwrap();
    let mut hashes: Vec<u64> = pool
        .indexer
        .dump_events()
        .await
        .unwrap()
        .into_iter()
        .filter(|event| event.worker_id == worker_id)
        .flat_map(|event| match event.event.data {
            KvCacheEventData::Stored(stored) => stored.blocks,
            other => panic!("a dump holds stored events: {other:?}"),
        })
        .map(|block| block.block_hash.0)
        .collect();
    hashes.sort_unstable();
    hashes
}

/// The applier holds a dump's chunks until the chunk with the end mark,
/// and then applies the worker's next events.
#[tokio::test]
async fn a_dump_lands_at_its_end_mark_and_events_follow() {
    let store = store(&[7]);
    let mut applier = BlockApplier::default();

    applier.apply(&store, dump(7, &[1, 2], None)).await.unwrap();
    assert!(blocks(&store, 7).await.is_empty());

    applier
        .apply(&store, dump(7, &[3], Some(10)))
        .await
        .unwrap();
    assert_eq!(blocks(&store, 7).await, [1, 2, 3]);

    let next = events(7, vec![stored(11, 4), removed(12, 1)]);
    applier.apply(&store, next).await.unwrap();
    assert_eq!(blocks(&store, 7).await, [2, 3, 4]);
}

/// A second dump replaces the worker's blocks and leaves another worker's
/// blocks alone.
#[tokio::test]
async fn a_second_dump_replaces_the_workers_blocks() {
    let store = store(&[7, 8]);
    let mut applier = BlockApplier::default();
    applier
        .apply(&store, dump(7, &[1, 2], Some(2)))
        .await
        .unwrap();
    applier.apply(&store, dump(8, &[1], Some(1))).await.unwrap();

    applier.apply(&store, dump(7, &[5], Some(9))).await.unwrap();
    assert_eq!(blocks(&store, 7).await, [5]);
    assert_eq!(blocks(&store, 8).await, [1]);

    applier
        .apply(&store, events(7, vec![stored(10, 6)]))
        .await
        .unwrap();
    assert_eq!(blocks(&store, 7).await, [5, 6]);
}

/// A skipped number is a gap, and so is an event before the session's dump.
#[tokio::test]
async fn an_event_out_of_sequence_is_a_gap() {
    let store = store(&[7]);
    let mut applier = BlockApplier::default();
    applier.apply(&store, dump(7, &[1], Some(1))).await.unwrap();

    let skipped = applier.apply(&store, events(7, vec![stored(3, 2)])).await;
    assert!(matches!(
        skipped,
        Err(Error::BlockGap {
            worker_id: 7,
            expected: Some(2),
            got: 3,
        })
    ));

    // A new session keeps the blocks and waits for the worker's dump.
    applier.session_started();
    assert_eq!(blocks(&store, 7).await, [1]);
    let early = applier.apply(&store, events(7, vec![stored(2, 2)])).await;
    assert!(matches!(early, Err(Error::BlockGap { expected: None, .. })));

    applier
        .apply(&store, dump(7, &[1, 2], Some(2)))
        .await
        .unwrap();
    applier
        .apply(&store, events(7, vec![stored(3, 3)]))
        .await
        .unwrap();
    assert_eq!(blocks(&store, 7).await, [1, 2, 3]);
}

/// The applier drops the batches of a worker that the store does not hold,
/// and removes the blocks of a worker that left.
#[tokio::test]
async fn an_unknown_worker_is_dropped_and_a_removed_one_loses_its_blocks() {
    let store = store(&[7]);
    let mut applier = BlockApplier::default();

    applier.apply(&store, dump(9, &[1], Some(1))).await.unwrap();
    applier
        .apply(&store, events(9, vec![stored(2, 2)]))
        .await
        .unwrap();
    assert!(blocks(&store, 9).await.is_empty());

    applier.apply(&store, dump(7, &[1], Some(1))).await.unwrap();
    applier.worker_removed(7).await;
    assert!(blocks(&store, 7).await.is_empty());

    // `retain` removes the blocks of a worker that a sync omitted.
    applier.apply(&store, dump(7, &[1], Some(1))).await.unwrap();
    store.remove_worker(7);
    applier.retain(&store).await;
    assert!(blocks(&store, 7).await.is_empty());
}

/// A stored event of the stream ends the dispatched prefix that waits for
/// its blocks, for an event after the dump and for the dump itself.
#[tokio::test]
async fn a_stored_event_clears_the_dispatched_prefix() {
    let store = store(&[7]);
    let mut applier = BlockApplier::default();
    let pools = store.fleet().handles.pools.snapshot();
    let prefixes = &pools.iter().next().expect("one pool").inflight_prefixes;
    let endpoint = "10.0.0.7:8000";

    prefixes.insert(1, endpoint.into(), HashSet::from([1]), 16, 16);
    applier
        .apply(&store, dump(7, &[1], Some(10)))
        .await
        .unwrap();
    assert!(prefixes.dispatches_for(endpoint).is_empty());

    prefixes.insert(2, endpoint.into(), HashSet::from([2, 3]), 32, 32);
    applier
        .apply(&store, events(7, vec![stored(11, 2)]))
        .await
        .unwrap();
    assert_eq!(prefixes.dispatches_for(endpoint).len(), 1);
    applier
        .apply(&store, events(7, vec![stored(12, 3)]))
        .await
        .unwrap();
    assert!(prefixes.dispatches_for(endpoint).is_empty());
}

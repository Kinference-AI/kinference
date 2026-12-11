use dynamo_kv_router::protocols::{
    ExternalSequenceBlockHash, KvCacheEvent, KvCacheRemoveData, KvCacheStoreData,
    KvCacheStoredBlockData, LocalBlockHash,
};
use kinference_fleet_state::pool::Pool;

use super::*;

type Updates = mpsc::Receiver<Result<pb::ConfigUpdate, Status>>;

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

/// Block `n` as the first block of its own chain.
fn root(worker_id: u64, n: u64) -> RouterEvent {
    event(
        worker_id,
        KvCacheEventData::Stored(KvCacheStoreData {
            parent_hash: None,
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

fn worker_upsert(id: u64, pool: &Pool) -> pb::Upsert {
    pb::Upsert {
        body: Some(pb::upsert::Body::Worker(pb::WorkerUpsert {
            worker_id: id,
            worker_set: Some(pb::WorkerSetKey {
                namespace: pool.key.namespace.clone(),
                name: pool.key.name.clone(),
            }),
            ..Default::default()
        })),
    }
}

fn update(upserts: Vec<pb::Upsert>, removes: Vec<u64>) -> pb::ConfigUpdate {
    pb::ConfigUpdate {
        upserts,
        removes: removes
            .into_iter()
            .map(|worker_id| pb::Remove {
                key: Some(pb::remove::Key::Worker(pb::WorkerKey { worker_id })),
            })
            .collect(),
        sync_complete: false,
        block_batches: Vec::new(),
    }
}

struct Harness {
    pool: Arc<Pool>,
    source: BlockSource,
    config: broadcast::Sender<pb::ConfigUpdate>,
    updates: Updates,
    cancel: CancellationToken,
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

/// A running stream over one pool, `a`, whose first update held `workers`.
fn stream(source: impl FnOnce(BlockSource) -> BlockSource, workers: &[u64]) -> Harness {
    let sinks = BlockSinks::default();
    let pool = Arc::new(Pool::from_spec_with_sinks(
        kinference_policy::PoolId::next(),
        &kinference_fleet_state::pool::test_spec("a"),
        &CancellationToken::new(),
        sinks.clone(),
    ));
    let source = source(BlockSource::unregistered(
        PoolRegistry::from_pools(vec![pool.clone()]),
        sinks,
    ));
    let bootstrap = update(
        workers.iter().map(|id| worker_upsert(*id, &pool)).collect(),
        Vec::new(),
    );
    let (config, rx) = broadcast::channel(16);
    let (tx, updates) = mpsc::channel(64);
    let cancel = CancellationToken::new();
    let stream = BlockStream::new(source.clone(), LoadSource::default(), &bootstrap);
    tokio::spawn(stream.run(rx, tx, "edge/llm".to_string(), cancel.clone()));
    Harness {
        pool,
        source,
        config,
        updates,
        cancel,
    }
}

async fn next(updates: &mut Updates) -> pb::ConfigUpdate {
    tokio::time::timeout(Duration::from_secs(5), updates.recv())
        .await
        .expect("an update in time")
        .expect("the stream is open")
        .expect("no status")
}

/// The chunks of one worker's dump, up to the chunk with the end mark.
async fn next_dump(updates: &mut Updates, worker_id: u64) -> (Vec<pb::BlockBatch>, u64) {
    let mut chunks = Vec::new();
    loop {
        let update = next(updates).await;
        for batch in update.block_batches {
            assert_eq!(batch.worker_id, worker_id);
            assert!(batch.dump, "{batch:?}");
            let end = batch.dump_end_seq;
            chunks.push(batch);
            if let Some(seq) = end {
                return (chunks, seq);
            }
        }
    }
}

fn stored_blocks(chunks: &[pb::BlockBatch]) -> usize {
    chunks
        .iter()
        .flat_map(|chunk| &chunk.events)
        .map(|event| match &event.kind {
            Some(pb::block_event::Kind::Stored(stored)) => stored.blocks.len(),
            other => panic!("a dump holds stored events: {other:?}"),
        })
        .sum()
}

/// The numbers of the worker's events in `update`, without its dump chunks.
fn seqs_of_events(update: &pb::ConfigUpdate, worker_id: u64) -> Vec<u64> {
    update
        .block_batches
        .iter()
        .filter(|batch| batch.worker_id == worker_id && !batch.dump)
        .flat_map(|batch| batch.events.iter().map(|event| event.seq))
        .collect()
}

fn seqs(update: &pb::ConfigUpdate, worker_id: u64) -> Vec<u64> {
    update
        .block_batches
        .iter()
        .filter(|batch| batch.worker_id == worker_id)
        .inspect(|batch| assert!(!batch.dump && batch.dump_end_seq.is_none()))
        .flat_map(|batch| batch.events.iter().map(|event| event.seq))
        .collect()
}

/// A worker of the first update gets one dump with the number of its last
/// event, and then its next events in order.
#[tokio::test]
async fn a_dump_follows_the_first_update_and_events_follow_the_dump() {
    let mut h2 = stream(|source| source, &[7]);
    for n in 1..=2 {
        h2.pool.blocks.apply(stored(7, n)).await;
    }
    h2.pool.blocks.apply(removed(7, 2)).await;
    // Events of a worker that the stream did not send stay off the stream.
    h2.pool.blocks.apply(stored(8, 1)).await;

    let (chunks, seq) = next_dump(&mut h2.updates, 7).await;
    assert!(seq <= 3, "the dump reflects at most the three events");
    assert_eq!(h2.source.dumps("connect"), 1);

    h2.pool.blocks.apply(stored(7, 2)).await;
    let mut got = Vec::new();
    while got.last() != Some(&4) {
        got.extend(seqs(&next(&mut h2.updates).await, 7));
    }
    // Every event above the dump's number, once and in order.
    assert_eq!(got, (seq + 1..=4).collect::<Vec<_>>());
    assert!(stored_blocks(&chunks) <= 2);
}

/// A full queue costs the worker a second dump on the open stream, and the
/// events after that dump continue from its number.
#[tokio::test]
async fn an_overflow_leads_to_a_second_dump() {
    let mut h = stream(|source| source.with_limits(2, CHUNK_BYTES), &[7]);
    let (_, first) = next_dump(&mut h.updates, 7).await;
    assert_eq!(first, 0);

    // Applied without a yield in between, so the stream's task drains
    // nothing before the queue is full.
    for n in 1..=20 {
        h.pool.blocks.apply(stored(7, n)).await;
    }

    let mut last = first;
    let end = loop {
        let update = next(&mut h.updates).await;
        if let Some(seq) = update.block_batches.iter().find_map(|b| b.dump_end_seq) {
            break seq;
        }
        for seq in seqs(&update, 7) {
            assert_eq!(seq, last + 1);
            last = seq;
        }
    };
    assert!(end > last, "the dump covers the events that the queue lost");
    assert!(h.source.dumps("overflow") >= 1);

    // The next event arrives as an event, or inside one more dump when
    // the queue still held events from before the first one.
    h.pool.blocks.apply(removed(7, 20)).await;
    loop {
        let update = next(&mut h.updates).await;
        let dumped = update.block_batches.iter().find_map(|b| b.dump_end_seq);
        if dumped == Some(21) || seqs_of_events(&update, 7).contains(&21) {
            break;
        }
    }
}

/// A dump above the chunk size arrives in several chunks, and only the last
/// one has the end mark.
#[tokio::test]
async fn a_large_dump_arrives_in_chunks() {
    let h = stream(|source| source, &[]);
    // Fifty chains of one block. The dump holds one event for each chain.
    for n in 1..=50 {
        h.pool.blocks.apply(root(7, n)).await;
    }
    let pool = h.pool.clone();
    drop(h);

    let sinks = BlockSinks::default();
    let source = BlockSource::unregistered(PoolRegistry::from_pools(vec![pool.clone()]), sinks)
        .with_limits(BLOCK_QUEUE_CAPACITY, 64);
    let bootstrap = update(vec![worker_upsert(7, &pool)], Vec::new());
    let (_config, rx) = broadcast::channel(16);
    let (tx, mut updates) = mpsc::channel(64);
    let cancel = CancellationToken::new();
    tokio::spawn(
        BlockStream::new(source, LoadSource::default(), &bootstrap).run(
            rx,
            tx,
            "edge/llm".to_string(),
            cancel.clone(),
        ),
    );

    let (chunks, seq) = next_dump(&mut updates, 7).await;
    assert_eq!(seq, 50);
    assert!(chunks.len() > 1, "{} chunks", chunks.len());
    assert_eq!(stored_blocks(&chunks), 50);
    assert!(
        chunks[..chunks.len() - 1]
            .iter()
            .all(|chunk| chunk.dump_end_seq.is_none())
    );
    assert!(chunks.iter().flat_map(|c| &c.events).all(|e| e.seq == 0));
    cancel.cancel();
}

/// A worker upsert on the open stream is forwarded first, and the worker's
/// dump follows it. A removed worker's events stay off the stream.
#[tokio::test]
async fn a_new_worker_gets_a_dump_after_its_upsert() {
    let mut h = stream(|source| source, &[]);
    h.pool.blocks.apply(stored(9, 1)).await;

    h.config
        .send(update(vec![worker_upsert(9, &h.pool)], Vec::new()))
        .unwrap();
    let forwarded = next(&mut h.updates).await;
    assert_eq!(forwarded.upserts.len(), 1);
    let (chunks, seq) = next_dump(&mut h.updates, 9).await;
    assert_eq!((stored_blocks(&chunks), seq), (1, 1));
    assert_eq!(h.source.dumps("new_worker"), 1);

    h.config.send(update(Vec::new(), vec![9])).unwrap();
    assert_eq!(next(&mut h.updates).await.removes.len(), 1);
    h.pool.blocks.apply(stored(9, 2)).await;
    let quiet = tokio::time::timeout(BLOCK_BATCH_INTERVAL * 4, h.updates.recv()).await;
    assert!(quiet.is_err(), "{quiet:?}");
}

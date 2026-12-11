//! Block events from a pool's feed in Kinference to a pool's index in
//! gatewayd, over a real connection with gatewayd's client.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use dynamo_kv_router::indexer::KvIndexerInterface;
use dynamo_kv_router::protocols::{
    ExternalSequenceBlockHash, KvCacheEvent, KvCacheEventData, KvCacheRemoveData, KvCacheStoreData,
    KvCacheStoredBlockData, LocalBlockHash, RouterEvent,
};
use gateway_cp_proto::v1 as pb;
use gateway_state::Store;
use kinference_configstream::server::{BlockSource, Listener, LoadSource, ServerState, spawn};
use kinference_configstream::snapshot::Snapshot;
use kinference_fleet_state::blocks::BlockSinks;
use kinference_fleet_state::pool::{Pool, PoolRegistry, test_spec};
use kinference_policy::PoolId;
use tokio_util::sync::CancellationToken;

const WORKER: u64 = 7;

fn event(data: KvCacheEventData) -> RouterEvent {
    RouterEvent::new(
        WORKER,
        KvCacheEvent {
            event_id: 0,
            data,
            dp_rank: 0,
        },
    )
}

/// Block `n` as the first block of its own chain.
fn stored(n: u64) -> RouterEvent {
    event(KvCacheEventData::Stored(KvCacheStoreData {
        parent_hash: None,
        start_position: None,
        blocks: vec![KvCacheStoredBlockData {
            block_hash: ExternalSequenceBlockHash(n),
            tokens_hash: LocalBlockHash(n),
            mm_extra_info: None,
        }],
    }))
}

fn removed(n: u64) -> RouterEvent {
    event(KvCacheEventData::Removed(KvCacheRemoveData {
        block_hashes: vec![ExternalSequenceBlockHash(n)],
    }))
}

/// One gateway, `edge/llm`, with the worker set of `pool` and one worker.
fn world(pool: &Pool) -> HashMap<(String, String), Snapshot> {
    let key = pb::WorkerSetKey {
        namespace: pool.key.namespace.clone(),
        name: pool.key.name.clone(),
    };
    let mut snapshot = Snapshot::default();
    snapshot.worker_sets.insert(
        pool.key.clone(),
        pb::WorkerSetUpsert {
            key: Some(key.clone()),
            name: pool.name.clone(),
            predictor: Some(pb::Predictor::default()),
            picker: Some(pb::Picker::default()),
            tokenize_mode: pb::TokenizeMode::Render as i32,
            ..Default::default()
        },
    );
    snapshot.workers.insert(
        WORKER,
        pb::WorkerUpsert {
            worker_id: WORKER,
            worker_set: Some(key),
            name: "prod/pod-a".into(),
            score_addr: "10.0.0.1:8000".into(),
            ..Default::default()
        },
    );
    HashMap::from([(("edge".to_string(), "llm".to_string()), snapshot)])
}

/// The hashes of the worker's blocks in the pool's index, sorted.
async fn blocks(pool: &Pool) -> Vec<u64> {
    pool.indexer.flush_and_wait().await.unwrap();
    let mut hashes: Vec<u64> = pool
        .indexer
        .dump_events()
        .await
        .unwrap()
        .into_iter()
        .filter(|event| event.worker_id == WORKER)
        .flat_map(|event| match event.event.data {
            KvCacheEventData::Stored(stored) => stored.blocks,
            other => panic!("a dump holds stored events: {other:?}"),
        })
        .map(|block| block.block_hash.0)
        .collect();
    hashes.sort_unstable();
    hashes
}

/// Waits until gatewayd's index holds `want` for the worker.
async fn gatewayd_holds(store: &Store, want: &[u64]) {
    let reached = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let pools = store.fleet().handles.pools.snapshot();
            if let Some(pool) = pools.iter().next()
                && blocks(pool).await == want
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    assert!(reached.is_ok(), "gatewayd's index never held {want:?}");
}

/// gatewayd's index follows Kinference's through a dump on connect, live
/// events, and a reconnect that missed a removal.
#[tokio::test]
async fn gatewayds_index_follows_kinferences() {
    let sinks = BlockSinks::default();
    let pool = Arc::new(Pool::from_spec_with_sinks(
        PoolId::next(),
        &test_spec("a"),
        &CancellationToken::new(),
        sinks.clone(),
    ));
    let source = BlockSource::new(
        PoolRegistry::from_pools(vec![pool.clone()]),
        sinks,
        &prometheus::Registry::new(),
    );
    let state = Arc::new(ServerState::new());
    state.publish(&world(&pool));

    // Blocks from before the connect arrive in the dump.
    for n in 1..=3 {
        pool.blocks.apply(stored(n)).await;
    }

    let listener = Listener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = listener.local_addr().unwrap();
    let first = CancellationToken::new();
    let server = spawn(
        listener,
        state.clone(),
        source.clone(),
        LoadSource::default(),
        first.clone(),
    );

    let store = Store::new();
    let (ready, _ready) = tokio::sync::watch::channel(false);
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let client = tokio::spawn(gateway_cp_client::run(
        gateway_cp_client::endpoint(format!("http://{addr}")).unwrap(),
        "edge/llm".to_string(),
        store.clone(),
        ready,
        async {
            let _ = stopped.await;
        },
    ));
    gatewayd_holds(&store, &[1, 2, 3]).await;

    // Live events.
    pool.blocks.apply(stored(4)).await;
    pool.blocks.apply(removed(1)).await;
    gatewayd_holds(&store, &[2, 3, 4]).await;

    // The server goes away, and Kinference's index changes meanwhile.
    first.cancel();
    server.await.unwrap();
    pool.blocks.apply(removed(2)).await;
    pool.blocks.apply(stored(5)).await;

    let listener = Listener::bind(addr).unwrap();
    let second = CancellationToken::new();
    let _server = spawn(
        listener,
        state,
        source,
        LoadSource::default(),
        second.clone(),
    );
    gatewayd_holds(&store, &[3, 4, 5]).await;
    assert_eq!(blocks(&pool).await, [3, 4, 5]);

    let _ = stop.send(());
    client.await.unwrap().unwrap();
    second.cancel();
}

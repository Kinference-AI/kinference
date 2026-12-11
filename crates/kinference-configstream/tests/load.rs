//! Load samples from Kinference's store to gatewayd's store, over a real
//! connection with gatewayd's client.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use gateway_cp_proto::v1 as pb;
use gateway_state::Store;
use kinference_configstream::server::{BlockSource, Listener, LoadSource, ServerState, spawn};
use kinference_configstream::snapshot::Snapshot;
use kinference_fleet_state::samples::{MetricsRegistry, MetricsSample};
use kinference_policy::PoolKey;
use tokio_util::sync::CancellationToken;

const FRESH: u64 = 7;
const STALE: u64 = 8;

/// One gateway, `edge/llm`, with one worker set and two workers.
fn world() -> HashMap<(String, String), Snapshot> {
    let key = pb::WorkerSetKey {
        namespace: None,
        name: "a".into(),
    };
    let mut snapshot = Snapshot::default();
    snapshot.worker_sets.insert(
        PoolKey {
            namespace: None,
            name: "a".into(),
        },
        pb::WorkerSetUpsert {
            key: Some(key.clone()),
            name: "a".into(),
            predictor: Some(pb::Predictor::default()),
            picker: Some(pb::Picker::default()),
            tokenize_mode: pb::TokenizeMode::Render as i32,
            ..Default::default()
        },
    );
    for (id, octet) in [(FRESH, 1), (STALE, 2)] {
        snapshot.workers.insert(
            id,
            pb::WorkerUpsert {
                worker_id: id,
                worker_set: Some(key.clone()),
                name: format!("prod/pod-{octet}"),
                score_addr: format!("10.0.0.{octet}:8000"),
                ..Default::default()
            },
        );
    }
    HashMap::from([(("edge".to_string(), "llm".to_string()), snapshot)])
}

fn scrape_of(scrape: &MetricsRegistry, worker: u64, waiting: u32, age: Duration) {
    scrape.record(
        worker,
        MetricsSample {
            waiting,
            running: 2,
            kv_cache_usage: 0.5,
            completions_total: 10,
            scraped_at: Some(Instant::now() - age),
            ..Default::default()
        },
    );
}

/// The values of a sample that travel on the stream.
fn values(sample: &MetricsSample) -> (u32, u32, u32, f32, f32, f32, f32) {
    (
        sample.waiting,
        sample.running,
        sample.swapped,
        sample.kv_cache_usage,
        sample.waiting_mean,
        sample.kv_cache_usage_mean,
        sample.completion_rate_per_sec,
    )
}

/// Waits until gatewayd's sample of `worker` holds the values of
/// Kinference's.
async fn gatewayd_follows(store: &Store, scrape: &MetricsRegistry, worker: u64, within: Duration) {
    let want = values(&scrape.sample(worker).expect("Kinference holds a sample"));
    let reached = tokio::time::timeout(within, async {
        loop {
            let held = store.fleet().handles.scrape.sample(worker);
            if held.as_ref().map(values) == Some(want) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        reached.is_ok(),
        "gatewayd's sample of {worker} never held {want:?}"
    );
}

/// gatewayd's samples follow Kinference's: the stored samples on connect,
/// with the age of each, and then each sample that the scrape stores.
#[tokio::test]
async fn gatewayds_load_follows_kinferences() {
    let scrape = Arc::new(MetricsRegistry::new());
    scrape_of(&scrape, FRESH, 3, Duration::ZERO);
    scrape_of(&scrape, STALE, 6, Duration::from_secs(30));
    let state = Arc::new(ServerState::new());
    state.publish(&world());

    let listener = Listener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = listener.local_addr().unwrap();
    let cancel = CancellationToken::new();
    let _server = spawn(
        listener,
        state,
        BlockSource::default(),
        LoadSource::new(scrape.clone()),
        cancel.clone(),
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

    // The stored samples arrive after the first sync, each with its age.
    gatewayd_follows(&store, &scrape, FRESH, Duration::from_secs(20)).await;
    gatewayd_follows(&store, &scrape, STALE, Duration::from_secs(20)).await;
    let held = &store.fleet().handles.scrape;
    assert!(held.age_ms_for(FRESH) < 5_000, "{}", held.age_ms_for(FRESH));
    assert!(
        held.age_ms_for(STALE) >= 30_000,
        "{}",
        held.age_ms_for(STALE)
    );

    // A sample that the scrape stores reaches gatewayd within two seconds,
    // with the means that Kinference computed.
    scrape_of(&scrape, FRESH, 9, Duration::ZERO);
    assert_eq!(scrape.sample(FRESH).unwrap().waiting_mean, 6.0);
    gatewayd_follows(&store, &scrape, FRESH, Duration::from_secs(2)).await;
    assert!(held.age_ms_for(FRESH) < 5_000, "{}", held.age_ms_for(FRESH));

    let _ = stop.send(());
    client.await.unwrap().unwrap();
    cancel.cancel();
}

use tokio::sync::{broadcast, mpsc};
use tokio_util::sync::CancellationToken;
use tonic::Status;

use super::*;
use crate::server::blocks::{BlockSource, BlockStream};

const TICK: Duration = Duration::from_millis(20);

type Updates = mpsc::Receiver<Result<pb::ConfigUpdate, Status>>;

struct Harness {
    scrape: Arc<MetricsRegistry>,
    config: broadcast::Sender<pb::ConfigUpdate>,
    updates: Updates,
    cancel: CancellationToken,
}

impl Drop for Harness {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

fn worker_upsert(worker_id: u64) -> pb::Upsert {
    pb::Upsert {
        body: Some(pb::upsert::Body::Worker(pb::WorkerUpsert {
            worker_id,
            worker_set: Some(pb::WorkerSetKey {
                namespace: None,
                name: "a".into(),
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

/// A running stream whose first update held `workers`. `scrape` holds the
/// samples from before the stream.
fn stream(scrape: Arc<MetricsRegistry>, workers: &[u64]) -> Harness {
    let bootstrap = update(
        workers.iter().map(|id| worker_upsert(*id)).collect(),
        vec![],
    );
    let (config, rx) = broadcast::channel(16);
    let (tx, updates) = mpsc::channel(64);
    let cancel = CancellationToken::new();
    let load = LoadSource::new(scrape.clone()).with_interval(TICK);
    let stream = BlockStream::new(BlockSource::default(), load, &bootstrap);
    tokio::spawn(stream.run(rx, tx, "edge/llm".to_string(), cancel.clone()));
    Harness {
        scrape,
        config,
        updates,
        cancel,
    }
}

fn scrape_of(scrape: &MetricsRegistry, worker: u64, waiting: u32, age: Duration) {
    scrape.record(
        worker,
        MetricsSample {
            waiting,
            running: 1,
            kv_cache_usage: 0.25,
            scraped_at: Some(Instant::now() - age),
            ..Default::default()
        },
    );
}

async fn next(updates: &mut Updates) -> pb::ConfigUpdate {
    tokio::time::timeout(Duration::from_secs(5), updates.recv())
        .await
        .expect("an update in time")
        .expect("the stream is open")
        .expect("no status")
}

fn loads(update: &pb::ConfigUpdate) -> Vec<pb::WorkerLoadUpsert> {
    update
        .upserts
        .iter()
        .filter_map(|upsert| match &upsert.body {
            Some(pb::upsert::Body::WorkerLoad(load)) => Some(*load),
            _ => None,
        })
        .collect()
}

/// The next update that holds a worker load.
async fn next_load(updates: &mut Updates) -> Vec<pb::WorkerLoadUpsert> {
    loop {
        let found = loads(&next(updates).await);
        if !found.is_empty() {
            return found;
        }
    }
}

/// The first tick sends the stored sample of each worker of the first
/// update, with the sample's age.
#[tokio::test]
async fn the_first_tick_sends_the_stored_load() {
    let scrape = Arc::new(MetricsRegistry::new());
    scrape_of(&scrape, 1, 3, Duration::from_secs(10));
    scrape_of(&scrape, 2, 5, Duration::ZERO);
    let mut h = stream(scrape, &[1, 2]);

    let found = next_load(&mut h.updates).await;

    assert_eq!(found.len(), 2);
    assert_eq!((found[0].worker_id, found[0].waiting), (1, 3));
    assert_eq!(found[0].waiting_mean, 3.0);
    assert_eq!(found[0].kv_cache_usage_mean, 0.25);
    assert!(found[0].age_ms >= 10_000, "{}", found[0].age_ms);
    assert_eq!((found[1].worker_id, found[1].waiting), (2, 5));
    assert!(found[1].age_ms < 5_000, "{}", found[1].age_ms);
}

/// Two samples of one worker between two ticks leave one upsert, with the
/// later sample.
#[tokio::test]
async fn a_tick_sends_only_the_latest_sample() {
    let mut h = stream(Arc::new(MetricsRegistry::new()), &[1]);
    scrape_of(&h.scrape, 1, 2, Duration::from_millis(10));
    scrape_of(&h.scrape, 1, 6, Duration::ZERO);

    let found = next_load(&mut h.updates).await;

    assert_eq!(found.len(), 1);
    assert_eq!(found[0].waiting, 6);
    assert_eq!(found[0].waiting_mean, 4.0);
}

/// The stream sends no load of a worker whose upsert it has not sent, and
/// none of a worker that it has removed.
#[tokio::test]
async fn load_of_a_worker_off_the_stream_is_dropped() {
    let mut h = stream(Arc::new(MetricsRegistry::new()), &[1, 2]);
    h.config.send(update(vec![], vec![2])).unwrap();
    assert_eq!(next(&mut h.updates).await.removes.len(), 1);
    scrape_of(&h.scrape, 1, 1, Duration::ZERO);
    scrape_of(&h.scrape, 2, 1, Duration::ZERO);
    scrape_of(&h.scrape, 9, 1, Duration::ZERO);

    let found = next_load(&mut h.updates).await;

    assert_eq!(found.iter().map(|l| l.worker_id).collect::<Vec<_>>(), [1]);
}

/// A worker that joins the stream gets its stored load after its upsert.
#[tokio::test]
async fn a_new_workers_load_follows_its_upsert() {
    let scrape = Arc::new(MetricsRegistry::new());
    scrape_of(&scrape, 2, 7, Duration::ZERO);
    let mut h = stream(scrape, &[1]);

    h.config
        .send(update(vec![worker_upsert(2)], vec![]))
        .unwrap();

    let mut upserted = false;
    let found = loop {
        let update = next(&mut h.updates).await;
        upserted |= update
            .upserts
            .iter()
            .any(|u| matches!(&u.body, Some(pb::upsert::Body::Worker(w)) if w.worker_id == 2));
        let found = loads(&update);
        if !found.is_empty() {
            break found;
        }
    };
    assert!(upserted, "the load came before the worker's upsert");
    assert_eq!((found[0].worker_id, found[0].waiting), (2, 7));
}

use gateway_state::Store;

use super::*;
use crate::apply::apply_update;

fn set_key() -> pb::WorkerSetKey {
    pb::WorkerSetKey {
        namespace: Some("infra".into()),
        name: "h100".into(),
    }
}

fn update(upserts: Vec<pb::upsert::Body>, removes: Vec<u64>) -> pb::ConfigUpdate {
    pb::ConfigUpdate {
        upserts: upserts
            .into_iter()
            .map(|body| pb::Upsert { body: Some(body) })
            .collect(),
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
    upserts.extend(workers.iter().map(|id| {
        pb::upsert::Body::Worker(pb::WorkerUpsert {
            worker_id: *id,
            worker_set: Some(set_key()),
            name: format!("infra/w-{id}"),
            score_addr: format!("10.0.0.{id}:8000"),
            ..Default::default()
        })
    }));
    apply_update(&store, update(upserts, vec![])).unwrap();
    store
}

fn load(worker_id: u64, age_ms: u32) -> pb::upsert::Body {
    pb::upsert::Body::WorkerLoad(pb::WorkerLoadUpsert {
        worker_id,
        waiting: 4,
        running: 2,
        swapped: 1,
        kv_cache_usage: 0.75,
        waiting_mean: 3.5,
        kv_cache_usage_mean: 0.5,
        completion_rate_per_sec: 1.25,
        age_ms,
    })
}

/// A load becomes the worker's sample, value for value.
#[test]
fn a_load_becomes_the_workers_sample() {
    let store = store(&[1]);

    apply_update(&store, update(vec![load(1, 0)], vec![])).unwrap();

    let sample = store.fleet().handles.scrape.sample(1).expect("a sample");
    assert_eq!((sample.waiting, sample.running, sample.swapped), (4, 2, 1));
    assert_eq!(sample.kv_cache_usage, 0.75);
    assert_eq!(sample.waiting_mean, 3.5);
    assert_eq!(sample.kv_cache_usage_mean, 0.5);
    assert_eq!(sample.completion_rate_per_sec, 1.25);
}

/// The sample's stamp lies the load's age in the past, so a stale load
/// reads as stale and a fresh one as fresh.
#[test]
fn the_stamp_lies_the_loads_age_in_the_past() {
    let store = store(&[1, 2]);

    apply_update(&store, update(vec![load(1, 0), load(2, 10_000)], vec![])).unwrap();

    let scrape = &store.fleet().handles.scrape;
    assert!(scrape.age_ms_for(1) < 5_000, "{}", scrape.age_ms_for(1));
    let stale = scrape.age_ms_for(2);
    assert!((10_000..15_000).contains(&stale), "{stale}");
}

/// A load of a worker that no pool has registered leaves no sample.
#[test]
fn a_load_of_an_unknown_worker_is_dropped() {
    let store = store(&[1]);

    apply_update(&store, update(vec![load(9, 0)], vec![])).unwrap();

    assert!(store.fleet().handles.scrape.sample(9).is_none());
}

/// The Remove of a worker removes the worker's load.
#[test]
fn a_workers_remove_drops_its_load() {
    let store = store(&[1]);
    apply_update(&store, update(vec![load(1, 0)], vec![])).unwrap();

    apply_update(&store, update(vec![], vec![1])).unwrap();

    assert!(store.fleet().handles.scrape.sample(1).is_none());
}

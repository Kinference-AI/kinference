use kinference_fleet_state::pool::test_spec;

use super::*;
use crate::key::RegisteredKeys;
use crate::store::Store;

fn key(name: &str) -> PoolKey {
    PoolKey::namespaced("infra", name)
}

fn worker_set(name: &str) -> WorkerSet {
    let mut spec = test_spec(name);
    spec.key = key(name);
    WorkerSet {
        spec,
        labels: BTreeMap::new(),
        aliases: Vec::new(),
        service_name: format!("{name}-svc"),
        kv_events_declared: true,
    }
}

fn worker(id: u64, set: &str, model: &str) -> Worker {
    Worker {
        id,
        worker_set: key(set),
        entry: WorkerEntry {
            worker_id_str: format!("infra/w-{id}"),
            model_name_hint: None,
            current_models: vec![model.to_string()],
            http_url: Some(format!("http://10.0.0.{id}:8000/")),
            indexed_group: None,
            initial_sync_complete: true,
            kv_events_observed: false,
            score_addr: format!("10.0.0.{id}:8000"),
            engine: None,
            pod_name: None,
            namespace: None,
            node_name: None,
            node_ip: None,
            pod_ip: None,
            availability_zone: None,
            instance_type: None,
        },
        models: vec![ModelEntry {
            name: model.to_string(),
            max_model_len: Some(4096),
        }],
    }
}

fn inference_pool(name: &str, sets: &[&str]) -> InferencePool {
    InferencePool {
        key: InferencePoolKey::new("infra", name),
        resource_version: "7".into(),
        policy: Arc::new(CompiledPolicy::serve_as_asked("<implicit>")),
        policy_source: None,
        destinations: sets
            .iter()
            .map(|s| Destination::WorkerSet(key(s)))
            .collect(),
    }
}

fn settings(ttl: u64) -> PickSettings {
    PickSettings {
        tokenizer_mount_dir: None,
        tokenizer_warmup: true,
        render_pool_max_idle_per_host: None,
        body_max_request_bytes: 1 << 20,
        body_max_total_bytes: 1 << 30,
        tenant_header: None,
        tenant_labels: TenantLabels::None,
        observation_ttl_secs: ttl,
    }
}

/// The ids of the workers in the registry of the worker set's pool.
fn registered(store: &Store, set: &str) -> Vec<u64> {
    let pools = store.fleet().handles.pools.snapshot();
    let mut ids = pools
        .iter()
        .find(|p| p.key == key(set))
        .map(|p| p.registry.ids())
        .unwrap_or_default();
    ids.sort_unstable();
    ids
}

/// The names of the pool's resolved destinations.
fn destinations(store: &Store, pool: &str) -> Vec<String> {
    let policy = store.fleet().policy.snapshot();
    policy
        .lookup("infra", pool)
        .map(|p| {
            p.destinations
                .iter()
                .map(|d| d.name().to_string())
                .collect()
        })
        .unwrap_or_default()
}

/// A worker that arrives before its worker set joins the pool's registry
/// when the worker set arrives.
#[tokio::test]
async fn a_worker_waits_for_its_worker_set() {
    let store = Store::new();
    store.upsert_worker(worker(1, "h100", "qwen"));
    assert!(store.fleet().handles.pools.snapshot().is_empty());

    store.upsert_worker_set(worker_set("h100"));
    assert_eq!(registered(&store, "h100"), vec![1]);
    let fleet = store.fleet();
    assert_eq!(fleet.handles.models.pools_for("qwen").len(), 1);
    assert_eq!(
        fleet.handles.scrape.models(1).models[0].max_model_len,
        Some(4096)
    );
}

/// A removed worker leaves the registry and the load samples.
#[tokio::test]
async fn a_removed_worker_leaves_its_pool() {
    let store = Store::new();
    store.upsert_worker_set(worker_set("h100"));
    store.upsert_worker(worker(1, "h100", "qwen"));
    store.upsert_worker(worker(2, "h100", "qwen"));

    store.remove_worker(1);
    assert_eq!(registered(&store, "h100"), vec![2]);
    assert!(store.fleet().handles.scrape.models(1).models.is_empty());
}

/// A worker's second upsert swaps its entry, and one that names another
/// worker set moves the worker.
#[tokio::test]
async fn a_worker_upsert_replaces_and_moves_the_worker() {
    let store = Store::new();
    store.upsert_worker_set(worker_set("h100"));
    store.upsert_worker_set(worker_set("a10"));
    store.upsert_worker(worker(1, "h100", "qwen"));

    store.upsert_worker(worker(1, "h100", "llama"));
    let pools = store.fleet().handles.pools.snapshot();
    let h100 = pools.iter().find(|p| p.key == key("h100")).unwrap();
    assert!(h100.registry.has_model("llama"));
    assert!(!h100.registry.has_model("qwen"));

    store.upsert_worker(worker(1, "a10", "llama"));
    assert!(registered(&store, "h100").is_empty());
    assert_eq!(registered(&store, "a10"), vec![1]);
}

/// New tuning for a known worker set keeps the pool's id and its workers.
#[tokio::test]
async fn a_worker_set_update_keeps_the_pool() {
    let store = Store::new();
    store.upsert_worker_set(worker_set("h100"));
    store.upsert_worker(worker(1, "h100", "qwen"));
    let pools = store.fleet().handles.pools.snapshot();
    let before = pools.iter().next().unwrap().clone();

    let mut tuned = worker_set("h100");
    tuned.spec.predictor.base_ms += 10.0;
    store.upsert_worker_set(tuned.clone());

    let pools = store.fleet().handles.pools.snapshot();
    let after = pools.iter().next().unwrap();
    assert_eq!(after.id, before.id);
    assert_eq!(after.predictor, tuned.spec.predictor);
    assert_eq!(registered(&store, "h100"), vec![1]);

    // The same worker set again publishes nothing.
    store.upsert_worker_set(tuned);
    let again = store.fleet().handles.pools.snapshot();
    assert!(Arc::ptr_eq(again.iter().next().unwrap(), after));
}

/// An inference pool resolves a destination while the store holds the
/// destination's worker set, in either order of arrival.
#[tokio::test]
async fn an_inference_pool_follows_its_worker_sets() {
    let store = Store::new();
    store.upsert_inference_pool(inference_pool("chat", &["h100", "a10"]));
    assert!(destinations(&store, "chat").is_empty());

    store.upsert_worker_set(worker_set("h100"));
    assert_eq!(destinations(&store, "chat"), vec!["h100"]);
    store.upsert_worker_set(worker_set("a10"));
    assert_eq!(destinations(&store, "chat"), vec!["h100", "a10"]);

    let policy = store.fleet().policy.snapshot();
    let pool = policy.lookup("infra", "chat").unwrap();
    let pools = store.fleet().handles.pools.snapshot();
    let resolved = pool.local_destinations().next().unwrap();
    assert_eq!(pools.get(resolved.pool_id).unwrap().key, key("h100"));
    assert_eq!(resolved.service_name, "h100-svc");
    assert_eq!(pool.resource_version, "7");

    store.remove_worker_set(&key("h100"));
    assert_eq!(destinations(&store, "chat"), vec!["a10"]);

    store.remove_inference_pool(&InferencePoolKey::new("infra", "chat"));
    assert!(store.fleet().policy.snapshot().is_empty());
}

/// A worker set that comes back gets a new pool, and takes its workers
/// back.
#[tokio::test]
async fn a_returning_worker_set_takes_its_workers_back() {
    let store = Store::new();
    store.upsert_worker_set(worker_set("h100"));
    store.upsert_worker(worker(1, "h100", "qwen"));
    let first = store.fleet().handles.pools.snapshot().as_slice()[0].id;

    store.remove_worker_set(&key("h100"));
    assert!(store.fleet().handles.pools.snapshot().is_empty());
    assert!(store.fleet().handles.models.pools_for("qwen").is_empty());

    store.upsert_worker_set(worker_set("h100"));
    assert_ne!(
        store.fleet().handles.pools.snapshot().as_slice()[0].id,
        first
    );
    assert_eq!(registered(&store, "h100"), vec![1]);
}

/// The pick settings reach a reader through the view, and the same
/// settings again wake no reader.
#[tokio::test]
async fn pick_settings_reach_the_view() {
    let store = Store::new();
    let mut seen = store.fleet().pick_settings.clone();
    assert!(seen.borrow().is_none());

    store.set_pick_settings(Some(settings(600)));
    assert!(seen.has_changed().unwrap());
    assert_eq!(seen.borrow_and_update().as_deref(), Some(&settings(600)));

    store.set_pick_settings(Some(settings(600)));
    assert!(!seen.has_changed().unwrap());
}

/// `retain` removes every fleet kind that the keep-set omits, and keeps
/// what the keep-set names.
#[tokio::test]
async fn retain_purges_each_fleet_kind() {
    let store = Store::new();
    for set in ["h100", "a10"] {
        store.upsert_worker_set(worker_set(set));
    }
    store.upsert_worker(worker(1, "h100", "qwen"));
    store.upsert_worker(worker(2, "h100", "qwen"));
    store.upsert_worker(worker(3, "a10", "qwen"));
    store.upsert_inference_pool(inference_pool("chat", &["h100"]));
    store.upsert_inference_pool(inference_pool("batch", &["a10"]));
    store.set_pick_settings(Some(settings(600)));

    let mut keep = RegisteredKeys::default();
    keep.worker_sets.insert(key("h100"));
    keep.workers.insert(1);
    keep.inference_pools
        .insert(InferencePoolKey::new("infra", "chat"));
    store.retain(&keep);

    let read = store.read();
    assert_eq!(
        read.registered_worker_set_keys().collect::<Vec<_>>(),
        [key("h100")]
    );
    assert_eq!(read.registered_worker_ids().collect::<Vec<_>>(), [1]);
    assert_eq!(read.registered_inference_pool_keys().count(), 1);
    assert!(!read.has_pick_settings());
    drop(read);
    assert_eq!(registered(&store, "h100"), vec![1]);
    assert_eq!(store.fleet().handles.pools.snapshot().len(), 1);

    keep.pick_settings = true;
    store.set_pick_settings(Some(settings(600)));
    store.retain(&keep);
    assert!(store.read().has_pick_settings());
}

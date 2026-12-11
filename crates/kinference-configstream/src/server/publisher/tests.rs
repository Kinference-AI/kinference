use std::time::Duration;

use gateway_cp_proto::v1 as pb;
use kinference_fleet::discovery::WorkerConfig;
use kinference_fleet_state::pool::{Pool, test_pool};
use kinference_fleet_state::samples::{ModelEntry, ModelsInfo};
use kinference_policy::secrets::SecretIndex;

use super::*;
use crate::fixtures::{
    gateway_backend, index, index_with, pool, pool_with, provider, secret, worker_set,
};
use crate::snapshot::GatewayId;
use kinference_policy::crd::GatewayBackend;

fn cfg() -> GatewayConfig {
    let cfg: GatewayConfig = serde_json::from_value(serde_json::json!({
        "selector": {"service": "kinference.kinference.svc:50051"},
        "gateways": [{
            "name": "edge/llm",
            "listeners": [{"name": "http", "port": 8080, "pool": "prod/chat"}],
        }],
    }))
    .expect("parses");
    cfg.validate().expect("valid");
    cfg
}

/// One gateway, `edge/llm`, with a TLS listener that names `edge/llm-cert`.
fn tls_cfg() -> GatewayConfig {
    let cfg: GatewayConfig = serde_json::from_value(serde_json::json!({
        "selector": {"service": "kinference.kinference.svc:50051"},
        "secret_namespaces": ["edge"],
        "gateways": [{
            "name": "edge/llm",
            "listeners": [{
                "name": "https",
                "port": 443,
                "tls": {"certificate_refs": ["edge/llm-cert"]},
                "pool": "prod/chat",
            }],
        }],
    }))
    .expect("parses");
    cfg.validate().expect("valid");
    cfg
}

fn cert(chain: &[u8]) -> SecretIndex {
    SecretIndex::build(&[secret(
        "edge",
        "llm-cert",
        &[("tls.crt", chain), ("tls.key", b"key")],
    )])
}

/// A store whose index is listed and holds `secrets`.
fn listed_secrets(secrets: &[Arc<k8s_openapi::api::core::v1::Secret>]) -> Arc<SecretStore> {
    let store = SecretStore::new();
    store.publish(Arc::new(SecretIndex::build(secrets)));
    store
}

/// A store whose index is listed and holds `backends`.
fn listed_backends(backends: &[Arc<GatewayBackend>]) -> Arc<GatewayBackendStore> {
    let store = GatewayBackendStore::new();
    store.publish(Arc::new(GatewayBackendIndex::build(backends)));
    store
}

/// `prod/chat` over the provider `prod/gpt`, which names the
/// `GatewayBackend` `prod/openai`.
fn chat_over_a_provider() -> PolicyIndex {
    index_with(
        &[pool_with("prod", "chat", &[], &["gpt"])],
        &[],
        &[provider("prod", "gpt", "openai")],
    )
}

/// `prod/openai` at `host`, with the API key `token` of `prod/openai-key`.
fn openai(host: &str) -> Arc<GatewayBackend> {
    gateway_backend(
        "prod",
        "openai",
        serde_json::json!({
            "baseURL": format!("https://{host}"),
            "auth": {"type": "ApiKey", "apiKey": {
                "secretRef": {"name": "openai-key", "key": "token"},
            }},
        }),
    )
}

fn dialable_hosts(update: &pb::ConfigUpdate) -> Vec<(String, String)> {
    update
        .upserts
        .iter()
        .filter_map(|u| match u.body.as_ref()? {
            pb::upsert::Body::Backend(b) => match b.kind.as_ref()? {
                pb::backend_upsert::Kind::Dialable(d) => Some((b.name.clone(), d.host.clone())),
                pb::backend_upsert::Kind::EndpointSet(_) => None,
            },
            _ => None,
        })
        .collect()
}

fn secret_chains(update: &pb::ConfigUpdate) -> Vec<(String, Vec<u8>)> {
    update
        .upserts
        .iter()
        .filter_map(|u| match u.body.as_ref()? {
            pb::upsert::Body::Secret(s) => Some((s.name.clone(), s.data["tls.crt"].clone())),
            _ => None,
        })
        .collect()
}

fn gateway() -> GatewayId {
    ("edge".to_string(), "llm".to_string())
}

fn register(pool: &Pool, num: u64, name: &str, endpoint: &str) {
    let entry = WorkerConfig {
        worker_id_str: name.to_string(),
        worker_id_num: num,
        endpoint: Some(endpoint.to_string()),
        ..Default::default()
    }
    .entry();
    assert!(pool.registry.register(num, entry));
}

/// `prod/chat` over the worker set `prod/a`, which became `fleet_pool`.
fn chat_over(fleet_pool: &Pool) -> PolicyIndex {
    index(
        &[pool("prod", "chat", &["a"])],
        &[worker_set("prod", "a", fleet_pool.id)],
    )
}

#[test]
fn listed_waits_for_the_policy_snapshot() {
    let pools = PoolMap::default();
    assert!(!listed(&cfg(), &PolicyIndex::default(), &pools));
    assert!(listed(&cfg(), &PolicyIndex::listed_empty(), &pools));
}

#[test]
fn listed_waits_for_discovery_of_each_worker_set_of_a_configured_pool() {
    let a = test_pool("a");
    let policy = chat_over(&a);
    let pools = PoolMap::from_pools(vec![a.clone()]);

    assert!(!listed(&cfg(), &policy, &pools));
    a.registry.mark_listed();
    assert!(listed(&cfg(), &policy, &pools));
    // The pool is gone from the fleet, and the policy snapshot is stale.
    assert!(!listed(&cfg(), &policy, &PoolMap::default()));
}

#[test]
fn listed_ignores_a_pool_that_no_listener_names() {
    let other = test_pool("other");
    let policy = index(
        &[pool("prod", "batch", &["other"])],
        &[worker_set("prod", "other", other.id)],
    );
    assert!(listed(&cfg(), &policy, &PoolMap::from_pools(vec![other])));
}

#[test]
fn listed_waits_for_a_worker_set_that_has_no_pool_yet() {
    let policy = index(
        &[pool("prod", "chat", &["a"])],
        &[worker_set("prod", "a", None)],
    );
    assert!(!listed(&cfg(), &policy, &PoolMap::default()));
}

/// `fleet` reads a worker's context length from the load samples and its
/// block size from the registry.
#[test]
fn fleet_holds_each_worker_with_its_models_and_block_size() {
    let a = test_pool("a");
    register(&a, 1, "pod-a", "10.0.0.1:8000");
    a.registry.set_served_models(1, &["qwen".to_string()]);
    let scrape = MetricsRegistry::new();
    scrape.record_models(
        1,
        ModelsInfo {
            models: vec![ModelEntry {
                name: "qwen".to_string(),
                max_model_len: Some(4096),
            }],
        },
    );

    let fleet = fleet(
        &PoolMap::from_pools(vec![a.clone()]),
        &scrape,
        &PickSettings::default(),
    );
    let set = &fleet.worker_sets[&a.id];
    assert_eq!(set.key, a.key);
    assert_eq!(set.predictor, a.predictor);
    let [worker] = set.workers.as_slice() else {
        panic!("one worker: {:?}", set.workers);
    };
    assert_eq!(worker.id, 1);
    assert_eq!(worker.score_addr, "10.0.0.1:8000");
    assert_eq!(worker.models, [("qwen".to_string(), Some(4096))]);
    assert_eq!(fleet.pick_settings, Some(PickSettings::default()));
}

fn worker_ids(update: &pb::ConfigUpdate) -> Vec<u64> {
    update
        .upserts
        .iter()
        .filter_map(|u| match u.body.as_ref()? {
            pb::upsert::Body::Worker(w) => Some(w.worker_id),
            _ => None,
        })
        .collect()
}

fn backend_endpoints(update: &pb::ConfigUpdate) -> Vec<(String, Vec<String>)> {
    update
        .upserts
        .iter()
        .filter_map(|u| match u.body.as_ref()? {
            pb::upsert::Body::Backend(b) => {
                let Some(pb::backend_upsert::Kind::EndpointSet(set)) = &b.kind else {
                    panic!("expected an endpoint set: {b:?}");
                };
                let names = set.endpoints.iter().map(|e| e.name.clone()).collect();
                Some((b.name.clone(), names))
            }
            _ => None,
        })
        .collect()
}

/// The publisher holds the first sync until discovery has listed, and then
/// sends a new worker to an open stream as one update.
#[tokio::test]
async fn publishes_after_the_first_list_and_on_each_worker_change() {
    let a = test_pool("a");
    register(&a, 1, "pod-a", "10.0.0.1:8000");
    let handles = PublisherHandles {
        policy: PolicyStore::new(),
        pools: PoolRegistry::from_pools(vec![a.clone()]),
        membership: Membership::default(),
        backends: listed_backends(&[]),
        secrets: listed_secrets(&[]),
        scrape: Arc::new(MetricsRegistry::new()),
        pick_settings: PickSettings::default(),
    };
    handles.policy.publish(Arc::new(chat_over(&a)));
    let (policy, membership) = (handles.policy.clone(), handles.membership.clone());
    let state = Arc::new(ServerState::new());
    let cancel = CancellationToken::new();
    let task = spawn_publisher(cfg(), handles, state.clone(), cancel.clone());

    assert!(
        tokio::time::timeout(Duration::from_millis(100), state.wait_synced())
            .await
            .is_err(),
        "no publish before discovery has listed"
    );

    a.registry.mark_listed();
    membership.bump();
    tokio::time::timeout(Duration::from_secs(5), state.wait_synced())
        .await
        .expect("the first publish");
    let mut updates = state.subscribe(&gateway());
    let first = state.bootstrap(&gateway());
    assert_eq!(
        backend_endpoints(&first),
        [("workerset/prod/a".to_string(), vec!["pod-a".to_string()])],
    );

    register(&a, 2, "pod-b", "10.0.0.2:8000");
    membership.bump();
    let update = tokio::time::timeout(Duration::from_secs(5), updates.recv())
        .await
        .expect("an update for the new worker")
        .expect("the channel is open");
    assert!(!update.sync_complete);
    // The backend with its new endpoint, and the worker.
    assert_eq!(update.upserts.len(), 2, "{:?}", update.upserts);
    assert_eq!(worker_ids(&update), [2]);
    assert_eq!(
        backend_endpoints(&update),
        [(
            "workerset/prod/a".to_string(),
            vec!["pod-a".to_string(), "pod-b".to_string()],
        )],
    );

    // A publish of an equal policy snapshot sends nothing.
    policy.publish(Arc::new(chat_over(&a)));
    assert!(
        tokio::time::timeout(Duration::from_millis(100), updates.recv())
            .await
            .is_err(),
    );

    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("the publisher ends on cancel")
        .expect("no panic");
}

/// The publisher holds the first sync until the Secrets have listed, and
/// then sends a rotated Secret to an open stream as one update.
#[tokio::test]
async fn publishes_after_the_secrets_list_and_on_each_secret_change() {
    let handles = PublisherHandles {
        policy: PolicyStore::new(),
        pools: PoolRegistry::from_pools(vec![]),
        membership: Membership::default(),
        backends: listed_backends(&[]),
        secrets: SecretStore::new(),
        scrape: Arc::new(MetricsRegistry::new()),
        pick_settings: PickSettings::default(),
    };
    handles
        .policy
        .publish(Arc::new(PolicyIndex::listed_empty()));
    let secrets = handles.secrets.clone();
    let state = Arc::new(ServerState::new());
    let cancel = CancellationToken::new();
    let task = spawn_publisher(tls_cfg(), handles, state.clone(), cancel.clone());

    assert!(
        tokio::time::timeout(Duration::from_millis(100), state.wait_synced())
            .await
            .is_err(),
        "no publish before the Secrets have listed"
    );

    secrets.publish(Arc::new(cert(b"old")));
    tokio::time::timeout(Duration::from_secs(5), state.wait_synced())
        .await
        .expect("the first publish");
    let mut updates = state.subscribe(&gateway());
    assert_eq!(
        secret_chains(&state.bootstrap(&gateway())),
        [("llm-cert".to_string(), b"old".to_vec())],
    );

    secrets.publish(Arc::new(cert(b"new")));
    let update = tokio::time::timeout(Duration::from_secs(5), updates.recv())
        .await
        .expect("an update for the rotated Secret")
        .expect("the channel is open");
    assert!(!update.sync_complete);
    assert_eq!(update.upserts.len(), 1, "{:?}", update.upserts);
    assert_eq!(
        secret_chains(&update),
        [("llm-cert".to_string(), b"new".to_vec())],
    );

    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("the publisher ends on cancel")
        .expect("no panic");
}

#[test]
fn missing_certificates_names_each_ref_without_a_secret_on_the_stream() {
    let cfg = tls_cfg();
    let translate = |secrets: &SecretIndex| {
        translate(
            &cfg,
            &PolicyIndex::listed_empty(),
            &Fleet::default(),
            &GatewayBackendIndex::listed_empty(),
            secrets,
        )
        .unwrap()
    };
    assert_eq!(
        missing_certificates(&cfg, &translate(&SecretIndex::listed_empty())),
        BTreeSet::from(["edge/llm-cert".to_string()]),
    );
    assert!(missing_certificates(&cfg, &translate(&cert(b"chain"))).is_empty());
}

/// The publisher holds the first sync until the `GatewayBackend` objects
/// have listed, and then sends a changed one to an open stream as one
/// update.
#[tokio::test]
async fn publishes_after_the_gateway_backends_list_and_on_each_change() {
    let handles = PublisherHandles {
        policy: PolicyStore::new(),
        pools: PoolRegistry::from_pools(vec![]),
        membership: Membership::default(),
        backends: GatewayBackendStore::new(),
        secrets: listed_secrets(&[]),
        scrape: Arc::new(MetricsRegistry::new()),
        pick_settings: PickSettings::default(),
    };
    handles.policy.publish(Arc::new(chat_over_a_provider()));
    let backends = handles.backends.clone();
    let state = Arc::new(ServerState::new());
    let cancel = CancellationToken::new();
    let task = spawn_publisher(cfg(), handles, state.clone(), cancel.clone());

    assert!(
        tokio::time::timeout(Duration::from_millis(100), state.wait_synced())
            .await
            .is_err(),
        "no publish before the GatewayBackend objects have listed"
    );

    backends.publish(Arc::new(GatewayBackendIndex::build(&[openai(
        "old.example.com",
    )])));
    tokio::time::timeout(Duration::from_secs(5), state.wait_synced())
        .await
        .expect("the first publish");
    let mut updates = state.subscribe(&gateway());
    assert_eq!(
        dialable_hosts(&state.bootstrap(&gateway())),
        [("prod/openai".to_string(), "old.example.com".to_string())],
    );

    backends.publish(Arc::new(GatewayBackendIndex::build(&[openai(
        "new.example.com",
    )])));
    let update = tokio::time::timeout(Duration::from_secs(5), updates.recv())
        .await
        .expect("an update for the changed GatewayBackend")
        .expect("the channel is open");
    assert!(!update.sync_complete);
    assert_eq!(update.upserts.len(), 1, "{:?}", update.upserts);
    assert_eq!(
        dialable_hosts(&update),
        [("prod/openai".to_string(), "new.example.com".to_string())],
    );

    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("the publisher ends on cancel")
        .expect("no panic");
}

/// `translate` over `cfg()` and `prod/chat` with the provider `prod/gpt`.
fn provider_world(
    backends: &GatewayBackendIndex,
    secrets: &SecretIndex,
) -> HashMap<GatewayId, Snapshot> {
    translate(
        &cfg(),
        &chat_over_a_provider(),
        &Fleet::default(),
        backends,
        secrets,
    )
    .unwrap()
}

#[test]
fn unusable_backends_names_each_reference_without_a_backend() {
    let secrets = SecretIndex::listed_empty();
    let absent = GatewayBackendIndex::listed_empty();
    let unusable = unusable_backends(&provider_world(&absent, &secrets), &absent);
    assert_eq!(unusable.len(), 1, "{unusable:?}");
    assert!(unusable.first().unwrap().starts_with("prod/openai: "));

    let invalid = GatewayBackendIndex::build(&[gateway_backend(
        "prod",
        "openai",
        serde_json::json!({"baseURL": "ftp://openai.example.com"}),
    )]);
    let unusable_invalid = unusable_backends(&provider_world(&invalid, &secrets), &invalid);
    assert_eq!(unusable_invalid.len(), 1, "{unusable_invalid:?}");
    assert_ne!(unusable_invalid, unusable);

    let valid = GatewayBackendIndex::build(&[openai("openai.example.com")]);
    assert!(unusable_backends(&provider_world(&valid, &secrets), &valid).is_empty());
}

#[test]
fn missing_backend_secrets_names_each_secret_that_the_stream_does_not_hold() {
    let backends = GatewayBackendIndex::build(&[gateway_backend(
        "prod",
        "openai",
        serde_json::json!({
            "baseURL": "https://openai.example.com",
            "tls": {"ca": {"name": "roots"}},
            "auth": {"type": "ApiKey", "apiKey": {
                "secretRef": {"name": "openai-key", "key": "token"},
            }},
        }),
    )]);
    let missing = missing_backend_secrets(&provider_world(&backends, &SecretIndex::listed_empty()));
    assert_eq!(
        missing,
        BTreeSet::from([
            "prod/openai-key#token".to_string(),
            "prod/roots".to_string()
        ]),
    );
    assert_eq!(outside(&cfg(), &missing), BTreeSet::from(["prod"]));

    // A Secret without the referenced key is still missing.
    let secrets = SecretIndex::build(&[
        secret("prod", "openai-key", &[("other", b"sk-1")]),
        secret("prod", "roots", &[("tls.crt", b"chain")]),
    ]);
    assert_eq!(
        missing_backend_secrets(&provider_world(&backends, &secrets)),
        BTreeSet::from(["prod/openai-key#token".to_string()]),
    );

    let secrets = SecretIndex::build(&[
        secret("prod", "openai-key", &[("token", b"sk-1")]),
        secret("prod", "roots", &[("tls.crt", b"chain")]),
    ]);
    assert!(missing_backend_secrets(&provider_world(&backends, &secrets)).is_empty());
}

#[test]
fn latch_reports_a_new_set_that_has_an_entry() {
    let set = |entries: &[&str]| entries.iter().map(|e| (*e).to_string()).collect();
    let mut latched = BTreeSet::new();
    assert!(!latch(&mut latched, set(&[])));
    assert!(latch(&mut latched, set(&["a"])));
    assert!(!latch(&mut latched, set(&["a"])));
    assert!(latch(&mut latched, set(&["a", "b"])));
    assert!(!latch(&mut latched, set(&[])));
    assert!(latch(&mut latched, set(&["a"])));
}

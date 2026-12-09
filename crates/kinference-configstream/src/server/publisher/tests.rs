use std::time::Duration;

use gateway_cp_proto::v1 as pb;
use kinference_fleet::discovery::WorkerConfig;
use kinference_fleet::pool::{Pool, test_pool};
use kinference_fleet::workers::WorkerEntry;
use kinference_policy::secrets::SecretIndex;

use super::*;
use crate::fixtures::{index, pool, secret, worker_set};
use crate::snapshot::GatewayId;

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
    let entry = WorkerEntry::from_config(&WorkerConfig {
        worker_id_str: name.to_string(),
        worker_id_num: num,
        endpoint: Some(endpoint.to_string()),
        ..Default::default()
    });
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

#[test]
fn workers_leaves_out_an_address_that_is_not_ip_and_port() {
    let a = test_pool("a");
    register(&a, 1, "pod-a", "10.0.0.1:8000");
    register(&a, 2, "pod-b", "vllm.example.com:8000");

    let workers = workers(&PoolMap::from_pools(vec![a.clone()]));
    assert_eq!(
        workers[&a.id],
        [Worker {
            name: "pod-a".to_string(),
            addr: "10.0.0.1:8000".parse().unwrap(),
        }],
    );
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
        secrets: listed_secrets(&[]),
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
    assert_eq!(update.upserts.len(), 1, "{:?}", update.upserts);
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
        secrets: SecretStore::new(),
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
            &Workers::default(),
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

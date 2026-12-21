//! From the `data_plane` section, the policy snapshot, the fleet's worker
//! sets and the watched Secrets to the one snapshot that every gatewayd of
//! the release receives. Pure: it takes data and returns data.
//!
pub mod dial;

use std::collections::HashMap;
use std::net::Ipv4Addr;

use gateway_cp_proto::v1 as pb;
use gateway_state::{BindKey, InferencePoolKey, ListenerKey, RouteKey, SecretKey};
use kinference_fleet_state::profile::{PickerConfig, PredictorConfig, TokenizeMode};
use kinference_policy::crd::ApiFormat;
use kinference_policy::resolve::{
    PolicyIndex, ResolvedDestination, ResolvedPool, ResolvedProvider, ResolvedWorkerSet,
};
use kinference_policy::secrets::{SecretIndex, TLS_CERT_KEY, TLS_KEY_KEY};
use kinference_policy::{PoolId, PoolKey};

use crate::config::DataPlaneConfig;
use crate::snapshot::{Snapshot, worker_set_key};
use dial::{credential, provider_dial};

/// The API calls that the picker supports.
const API_PATHS: [&str; 3] = [
    "/v1/chat/completions",
    "/v1/messages",
    "/v1/messages/count_tokens",
];

/// One registered worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Worker {
    pub id: u64,
    pub name: String,
    /// The address that a pick names.
    pub score_addr: String,
    pub http_url: Option<String>,
    /// Each served model and its context length.
    pub models: Vec<(String, Option<u32>)>,
    /// Whether ingest finished the worker's first sync.
    pub synced: bool,
    pub block_size: Option<u32>,
}

/// One worker set's pool: its tuning and its registered workers.
#[derive(Debug, Clone, PartialEq)]
pub struct WorkerSet {
    pub key: PoolKey,
    pub name: String,
    pub profile: String,
    pub predictor: PredictorConfig,
    pub picker: PickerConfig,
    pub tokenize_mode: TokenizeMode,
    pub render_base_url: Option<String>,
    pub workers: Vec<Worker>,
}

/// What a gatewayd needs to pick, beside the policy snapshot.
#[derive(Debug, Clone, Default)]
pub struct Fleet {
    /// By the worker set's pool id in this process.
    pub worker_sets: HashMap<PoolId, WorkerSet>,
}

/// The name of the one listener on the inbound port.
const LISTENER: &str = "http";

/// One bind on the inbound port and one listener without a hostname or TLS.
/// For an accepted pool, the snapshot also holds the inference pool, its
/// worker sets and their workers, and when the pool has a destination, one
/// route and the secrets that its providers name.
/// Without a route, gatewayd answers 404.
pub fn translate(
    data_plane: &DataPlaneConfig,
    policy: &PolicyIndex,
    fleet: &Fleet,
    secrets: &SecretIndex,
) -> Snapshot {
    let mut snapshot = Snapshot::default();
    let port = data_plane.inbound_port.get();
    let bind = bind_name(port);
    snapshot.binds.insert(
        BindKey::new(&bind),
        pb::BindUpsert {
            name: bind.clone(),
            address: Ipv4Addr::UNSPECIFIED.to_string(),
            port: u32::from(port),
            bind_protocol: pb::BindProtocol::Http as i32,
        },
    );
    let listener_key = ListenerKey::new(BindKey::new(&bind), LISTENER);
    snapshot.listeners.insert(
        listener_key.clone(),
        pb::ListenerUpsert {
            key: Some(pb::ListenerKey {
                bind: bind.clone(),
                name: LISTENER.to_string(),
            }),
            hostname: String::new(),
            has_hostname: false,
            tls: None,
        },
    );

    let Some(pool) = policy.accepted() else {
        return snapshot;
    };
    insert_inference_pool(&mut snapshot, pool, fleet);
    // A pick has nothing to choose in a pool without a destination.
    if pool.destinations.is_empty() {
        return snapshot;
    }
    for p in providers(pool) {
        insert_provider_secrets(&mut snapshot, p, secrets);
    }
    snapshot.routes.insert(
        RouteKey::new(listener_key, route_name(pool)),
        route(&bind, pool),
    );
    snapshot
}

/// The secret of one certificate Secret, with `tls.crt` and `tls.key` only.
/// A Secret without `tls.key` travels with an empty key.
///
/// `None` for an absent Secret and for one without a UTF-8 chain. gatewayd
/// rejects the whole update that holds such a secret.
fn tls_secret(ns: &str, name: &str, secrets: &SecretIndex) -> Option<pb::SecretUpsert> {
    let (cert, key) = secrets.get(ns, name)?.certificate()?;
    Some(pb::SecretUpsert {
        namespace: ns.to_string(),
        name: name.to_string(),
        r#type: pb::SecretType::Tls as i32,
        data: HashMap::from([
            (TLS_CERT_KEY.to_string(), cert.to_vec()),
            (TLS_KEY_KEY.to_string(), key.to_vec()),
        ]),
    })
}

/// A new port gives a new bind, so gatewayd closes the old socket.
fn bind_name(port: u16) -> String {
    format!("inbound:{port}")
}

fn route_name(pool: &ResolvedPool) -> String {
    format!("{}/{}", pool.namespace, pool.name)
}

fn providers(pool: &ResolvedPool) -> impl Iterator<Item = &ResolvedProvider> {
    pool.destinations
        .iter()
        .filter_map(ResolvedDestination::as_provider)
}

/// The secrets that `p` names.
///
/// A provider travels without a secret that is absent. gatewayd then fails
/// the dial until the secret arrives.
fn insert_provider_secrets(snapshot: &mut Snapshot, p: &ResolvedProvider, secrets: &SecretIndex) {
    let Some(backend) = &p.backend else {
        unreachable!("resolve gives every provider a backend");
    };
    let dial = provider_dial(&p.namespace, backend);
    if let Some(ca) = dial.tls.as_ref().and_then(|tls| tls.ca.as_ref())
        && let Some(secret) = tls_secret(&ca.namespace, &ca.name, secrets)
    {
        snapshot
            .secrets
            .insert(SecretKey::new(&ca.namespace, &ca.name), secret);
    }
    if let Some((secret, data_key)) = credential(&dial) {
        insert_credential(snapshot, secret, data_key, secrets);
    }
}

/// Adds one data key of a Secret to the snapshot's opaque secret. Only the
/// referenced key travels, and several providers may name several keys of
/// one Secret, so the keys merge.
///
/// A secret has one shape on the stream. A Secret that a CA reference also
/// names travels as a certificate, and its credential does not travel.
fn insert_credential(
    snapshot: &mut Snapshot,
    secret: &pb::SecretKey,
    data_key: &str,
    secrets: &SecretIndex,
) {
    let Some(value) = secrets
        .get(&secret.namespace, &secret.name)
        .and_then(|data| data.get(data_key))
    else {
        return;
    };
    let entry = snapshot
        .secrets
        .entry(SecretKey::new(&secret.namespace, &secret.name))
        .or_insert_with(|| pb::SecretUpsert {
            namespace: secret.namespace.clone(),
            name: secret.name.clone(),
            r#type: pb::SecretType::Opaque as i32,
            data: HashMap::new(),
        });
    if entry.r#type == pb::SecretType::Opaque as i32 {
        entry.data.insert(data_key.to_string(), value.to_vec());
    }
}

/// The inference pool, each of its worker sets that `fleet` holds, and the
/// workers of those worker sets. A local destination whose worker set
/// `fleet` lacks is left out of the pool.
fn insert_inference_pool(snapshot: &mut Snapshot, pool: &ResolvedPool, fleet: &Fleet) {
    let key = InferencePoolKey::new(&pool.namespace, &pool.name);
    if snapshot.inference_pools.contains_key(&key) {
        return;
    }
    let mut destinations = Vec::with_capacity(pool.destinations.len());
    for d in &pool.destinations {
        let kind = match d {
            ResolvedDestination::Local(ws) => {
                let Some(set) = fleet.worker_sets.get(&ws.pool_id) else {
                    continue;
                };
                snapshot
                    .worker_sets
                    .entry(set.key.clone())
                    .or_insert_with(|| worker_set(ws, set));
                for w in &set.workers {
                    snapshot.workers.insert(w.id, worker(w, &set.key));
                }
                pb::destination::Kind::WorkerSet(worker_set_key(&set.key))
            }
            ResolvedDestination::Provider(p) => {
                pb::destination::Kind::Provider(provider_destination(p))
            }
        };
        destinations.push(pb::Destination { kind: Some(kind) });
    }
    let policy = match &pool.policy_source {
        Some(spec) => pb::inference_pool_upsert::Policy::Source(pb::PolicySource {
            name: pool.policy.name.clone(),
            spec_json: serde_json::to_string(spec.as_ref())
                .expect("an InferencePolicy spec serializes to JSON"),
        }),
        None => pb::inference_pool_upsert::Policy::ServeAsAsked(pool.policy.name.clone()),
    };
    snapshot.inference_pools.insert(
        key,
        pb::InferencePoolUpsert {
            key: Some(pb::InferencePoolKey {
                namespace: pool.namespace.clone(),
                name: pool.name.clone(),
            }),
            resource_version: pool.resource_version.clone(),
            destinations,
            policy: Some(policy),
        },
    );
}

fn provider_destination(p: &ResolvedProvider) -> pb::ProviderDestination {
    let api = match p.api {
        ApiFormat::OpenAI => pb::ApiFormat::Openai,
        ApiFormat::Anthropic => pb::ApiFormat::Anthropic,
        ApiFormat::Bedrock => pb::ApiFormat::Bedrock,
        ApiFormat::VertexAI => pb::ApiFormat::VertexAi,
        ApiFormat::AzureOpenAI => pb::ApiFormat::AzureOpenai,
    };
    pb::ProviderDestination {
        namespace: p.namespace.clone(),
        name: p.name.clone(),
        labels: p.labels.clone().into_iter().collect(),
        dial: p
            .backend
            .as_deref()
            .map(|backend| provider_dial(&p.namespace, backend)),
        api: api as i32,
        path: p.path.clone(),
        models: p
            .models
            .iter()
            .map(|m| pb::ProviderModel {
                name: m.name.clone(),
                aliases: m.aliases.clone(),
                context_window: m.context_window,
            })
            .collect(),
    }
}

fn worker_set(ws: &ResolvedWorkerSet, set: &WorkerSet) -> pb::WorkerSetUpsert {
    let tokenize_mode = match set.tokenize_mode {
        TokenizeMode::Render => pb::TokenizeMode::Render,
        TokenizeMode::Local => pb::TokenizeMode::Local,
        TokenizeMode::Compare => pb::TokenizeMode::Compare,
    };
    pb::WorkerSetUpsert {
        key: Some(worker_set_key(&set.key)),
        name: set.name.clone(),
        labels: ws.labels.clone().into_iter().collect(),
        aliases: ws
            .aliases
            .iter()
            .map(|a| pb::ModelAlias {
                name: a.name.clone(),
                aliases: a.aliases.clone(),
            })
            .collect(),
        service_name: ws.service_name.clone(),
        kv_events_declared: ws.kv_events_declared,
        profile: set.profile.clone(),
        predictor: Some(predictor(&set.predictor)),
        picker: Some(picker(&set.picker)),
        tokenize_mode: tokenize_mode as i32,
        render_base_url: set.render_base_url.clone(),
    }
}

// Destructured without `..`, so a new field of the config fails the build
// until the message has it.
fn predictor(cfg: &PredictorConfig) -> pb::Predictor {
    let PredictorConfig {
        base_ms,
        queue_ms_per_entry,
        attention_uncached_token_ms,
        attention_uncached_per_every_token_ms,
        cache_pressure_penalty_ms,
        saturated_cold_ms_per_entry,
        cache_pressure_saturated_threshold,
        q_running_penalty_peak_ms,
        q_running_penalty_peak_qr,
        q_running_penalty_falloff_qr,
        inflight_concurrent_capacity,
        forward_pass_ms,
        expected_overlap_alpha,
    } = *cfg;
    pb::Predictor {
        base_ms,
        queue_ms_per_entry,
        attention_uncached_token_ms,
        attention_uncached_per_every_token_ms,
        cache_pressure_penalty_ms,
        saturated_cold_ms_per_entry,
        cache_pressure_saturated_threshold,
        q_running_penalty_peak_ms,
        q_running_penalty_peak_qr,
        q_running_penalty_falloff_qr,
        inflight_concurrent_capacity,
        forward_pass_ms,
        expected_overlap_alpha,
    }
}

fn picker(cfg: &PickerConfig) -> pb::Picker {
    let PickerConfig {
        top_k_min,
        top_k_fraction,
        inflight_tracking,
        tie_tolerance_ms,
        replication_threshold_pct,
        replication_warm_target,
        replication_warm_threshold_fraction,
    } = *cfg;
    pb::Picker {
        top_k_min,
        top_k_fraction,
        inflight_tracking,
        tie_tolerance_ms,
        replication_threshold_pct,
        replication_warm_target,
        replication_warm_threshold_fraction,
    }
}

fn worker(w: &Worker, set: &PoolKey) -> pb::WorkerUpsert {
    pb::WorkerUpsert {
        worker_id: w.id,
        worker_set: Some(worker_set_key(set)),
        name: w.name.clone(),
        score_addr: w.score_addr.clone(),
        http_url: w.http_url.clone(),
        models: w
            .models
            .iter()
            .map(|(name, context_length)| pb::WorkerModel {
                name: name.clone(),
                context_length: *context_length,
            })
            .collect(),
        synced: w.synced,
        block_size: w.block_size,
    }
}

/// The route of the listener: each API path for every host, and the
/// reference to `pool`.
fn route(bind: &str, pool: &ResolvedPool) -> pb::HttpRouteUpsert {
    let matches = API_PATHS
        .iter()
        .map(|path| pb::HttpMatch {
            path: Some(pb::PathMatch {
                kind: pb::PathMatchKind::Exact as i32,
                value: (*path).to_string(),
            }),
            ..Default::default()
        })
        .collect();
    pb::HttpRouteUpsert {
        key: Some(pb::RouteKey {
            bind: bind.to_string(),
            listener: LISTENER.to_string(),
            name: route_name(pool),
        }),
        matches,
        filters: Vec::new(),
        inference_pool: Some(pb::InferencePoolKey {
            namespace: pool.namespace.clone(),
            name: pool.name.clone(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU16;
    use std::sync::Arc;

    use k8s_openapi::api::core::v1::Secret;

    use super::*;
    use crate::fixtures::{
        index, index_with, pool, pool_with, provider, secret as k8s_secret, worker_set,
    };
    use kinference_policy::crd::InferenceProvider;

    const BIND: &str = "inbound:8080";

    fn data_plane(port: u16) -> DataPlaneConfig {
        DataPlaneConfig {
            inbound_port: NonZeroU16::new(port).unwrap(),
        }
    }

    /// `translate` on the inbound port 8080, without Secrets.
    fn translate_on_8080(policy: &PolicyIndex, fleet: &Fleet) -> Snapshot {
        translate(
            &data_plane(8080),
            policy,
            fleet,
            &SecretIndex::listed_empty(),
        )
    }

    fn worker(id: u64, name: &str, addr: &str) -> Worker {
        Worker {
            id,
            name: name.to_string(),
            score_addr: addr.to_string(),
            http_url: None,
            models: vec![("qwen".to_string(), Some(4096))],
            synced: true,
            block_size: Some(32),
        }
    }

    /// A fleet with one worker set for each `(pool id, name, workers)`.
    fn fleet(sets: Vec<(PoolId, &str, Vec<Worker>)>) -> Fleet {
        Fleet {
            worker_sets: sets
                .into_iter()
                .map(|(id, name, workers)| {
                    let set = WorkerSet {
                        key: PoolKey::namespaced("prod", name),
                        name: format!("prod/{name}"),
                        profile: "default".to_string(),
                        predictor: PredictorConfig::default(),
                        picker: PickerConfig::default(),
                        tokenize_mode: TokenizeMode::Render,
                        render_base_url: None,
                        workers,
                    };
                    (id, set)
                })
                .collect(),
        }
    }

    fn listener_key() -> ListenerKey {
        ListenerKey::new(BindKey::new(BIND), LISTENER)
    }

    #[test]
    fn the_inbound_port_gives_one_bind_and_one_listener_without_a_hostname_or_tls() {
        let snapshot = translate(
            &data_plane(9090),
            &PolicyIndex::listed_empty(),
            &Fleet::default(),
            &SecretIndex::listed_empty(),
        );

        assert_eq!(snapshot.binds.len(), 1);
        assert_eq!(
            snapshot.binds.get(&BindKey::new("inbound:9090")),
            Some(&pb::BindUpsert {
                name: "inbound:9090".to_string(),
                address: "0.0.0.0".to_string(),
                port: 9090,
                bind_protocol: pb::BindProtocol::Http as i32,
            }),
        );
        assert_eq!(snapshot.listeners.len(), 1);
        assert_eq!(
            snapshot
                .listeners
                .get(&ListenerKey::new(BindKey::new("inbound:9090"), "http")),
            Some(&pb::ListenerUpsert {
                key: Some(pb::ListenerKey {
                    bind: "inbound:9090".to_string(),
                    name: "http".to_string(),
                }),
                hostname: String::new(),
                has_hostname: false,
                tls: None,
            }),
        );
        assert!(snapshot.routes.is_empty());
        assert!(snapshot.secrets.is_empty());
    }

    #[test]
    fn the_accepted_pool_gets_one_route_on_each_api_path_for_every_host() {
        let a = PoolId::from_raw(1);
        let b = PoolId::from_raw(2);
        let policy = index(
            &[pool("prod", "chat", &["b", "a"])],
            &[worker_set("prod", "a", a), worker_set("prod", "b", b)],
        );
        let snapshot = translate_on_8080(&policy, &Fleet::default());

        assert_eq!(snapshot.routes.len(), 1);
        let route = &snapshot.routes[&RouteKey::new(listener_key(), "prod/chat")];
        assert_eq!(
            route.key,
            Some(pb::RouteKey {
                bind: BIND.to_string(),
                listener: "http".to_string(),
                name: "prod/chat".to_string(),
            }),
        );
        let matches: Vec<(&str, bool, i32, &str)> = route
            .matches
            .iter()
            .map(|m| {
                let path = m.path.as_ref().unwrap();
                (m.host.as_str(), m.has_host, path.kind, path.value.as_str())
            })
            .collect();
        let exact = pb::PathMatchKind::Exact as i32;
        assert_eq!(
            matches,
            [
                ("", false, exact, "/v1/chat/completions"),
                ("", false, exact, "/v1/messages"),
                ("", false, exact, "/v1/messages/count_tokens"),
            ],
        );
        assert_eq!(route.filters, []);
        assert_eq!(
            route.inference_pool,
            Some(pb::InferencePoolKey {
                namespace: "prod".to_string(),
                name: "chat".to_string(),
            }),
        );
        assert!(snapshot.extensions.is_empty());
    }

    /// The snapshot holds the accepted pool, its worker sets and their
    /// workers, and nothing of a conflicted pool.
    #[test]
    fn only_the_accepted_pool_and_its_fleet_state_travel() {
        let (a, b) = (PoolId::from_raw(1), PoolId::from_raw(2));
        // Neither pool has a timestamp, so `chat` wins on the name.
        let policy = index(
            &[
                pool("prod", "zz-batch", &["b"]),
                pool("prod", "chat", &["a"]),
            ],
            &[worker_set("prod", "a", a), worker_set("prod", "b", b)],
        );
        let fleet = fleet(vec![
            (a, "a", vec![worker(1, "pod-a", "10.0.0.1:8000")]),
            (b, "b", vec![worker(2, "pod-b", "10.0.0.2:8000")]),
        ]);
        let snapshot = translate_on_8080(&policy, &fleet);

        let key = PoolKey::namespaced("prod", "a");
        assert_eq!(snapshot.worker_sets.keys().collect::<Vec<_>>(), [&key]);
        assert_eq!(snapshot.workers.keys().collect::<Vec<_>>(), [&1]);
        assert_eq!(
            snapshot.routes.keys().collect::<Vec<_>>(),
            [&RouteKey::new(listener_key(), "prod/chat")],
        );
        let set = &snapshot.worker_sets[&key];
        assert_eq!(set.service_name, "a");
        assert_eq!(set.tokenize_mode, pb::TokenizeMode::Render as i32);
        let worker = &snapshot.workers[&1];
        assert_eq!(worker.worker_set, Some(worker_set_key(&key)));
        assert_eq!(worker.models[0].context_length, Some(4096));
        assert_eq!(worker.block_size, Some(32));

        let [pool] = snapshot.inference_pools.values().collect::<Vec<_>>()[..] else {
            panic!("one inference pool: {:?}", snapshot.inference_pools);
        };
        assert_eq!(pool.key.as_ref().unwrap().name, "chat");
        assert_eq!(
            pool.destinations[0].kind,
            Some(pb::destination::Kind::WorkerSet(worker_set_key(&key))),
        );
        assert!(matches!(
            pool.policy,
            Some(pb::inference_pool_upsert::Policy::ServeAsAsked(_))
        ));
    }

    /// A destination whose worker set the fleet lacks is left out of the
    /// inference pool.
    #[test]
    fn an_inference_pool_leaves_out_a_worker_set_without_a_pool() {
        let policy = index(
            &[pool("prod", "chat", &["a"])],
            &[worker_set("prod", "a", PoolId::from_raw(1))],
        );
        let snapshot = translate_on_8080(&policy, &Fleet::default());

        let pool = &snapshot.inference_pools[&InferencePoolKey::new("prod", "chat")];
        assert!(pool.destinations.is_empty());
        assert!(snapshot.worker_sets.is_empty());
    }

    #[test]
    fn without_an_accepted_pool_or_a_destination_there_is_no_route() {
        // `prod/chat` lists a worker set that does not exist. `other/chat`
        // lies outside the release namespace.
        for policy in [
            PolicyIndex::listed_empty(),
            index(&[pool("prod", "chat", &["gone"])], &[]),
            index(
                &[pool("other", "chat", &["a"])],
                &[worker_set("other", "a", PoolId::from_raw(1))],
            ),
        ] {
            let snapshot = translate_on_8080(&policy, &Fleet::default());
            assert_eq!(snapshot.listeners.len(), 1);
            assert!(snapshot.routes.is_empty());
        }
    }

    const API_KEY: &str = "ApiKey";

    /// A provider of `prod` at `https://{name}.example.com/v1` that spends
    /// the data key `key` of the Secret `secret`.
    fn keyed_provider(name: &str, secret: &str, key: &str) -> Arc<InferenceProvider> {
        provider(
            "prod",
            name,
            serde_json::json!({
                "baseURL": format!("https://{name}.example.com/v1"),
                "auth": {"type": API_KEY, "apiKey": {"secretRef": {"name": secret, "key": key}}},
            }),
        )
    }

    /// `translate` over the accepted pool `prod/chat`, which lists the
    /// worker set `a` and `providers`.
    fn translate_providers(
        providers: &[Arc<InferenceProvider>],
        secrets: &[Arc<Secret>],
    ) -> Snapshot {
        let names: Vec<&str> = providers
            .iter()
            .filter_map(|p| p.metadata.name.as_deref())
            .collect();
        let policy = index_with(
            &[pool_with("prod", "chat", &["a"], &names)],
            &[worker_set("prod", "a", PoolId::from_raw(1))],
            providers,
        );
        translate(
            &data_plane(8080),
            &policy,
            &Fleet::default(),
            &SecretIndex::build(secrets),
        )
    }

    /// The provider destinations of `prod/chat`, in the pool's order.
    fn provider_destinations(snapshot: &Snapshot) -> Vec<&pb::ProviderDestination> {
        snapshot.inference_pools[&InferencePoolKey::new("prod", "chat")]
            .destinations
            .iter()
            .filter_map(|d| match &d.kind {
                Some(pb::destination::Kind::Provider(p)) => Some(p),
                _ => None,
            })
            .collect()
    }

    fn provider_names(snapshot: &Snapshot) -> Vec<&str> {
        provider_destinations(snapshot)
            .iter()
            .map(|p| p.name.as_str())
            .collect()
    }

    fn dial_of<'a>(snapshot: &'a Snapshot, provider: &str) -> &'a pb::ProviderDial {
        provider_destinations(snapshot)
            .into_iter()
            .find(|p| p.name == provider)
            .and_then(|p| p.dial.as_ref())
            .expect("a provider with dial settings")
    }

    #[test]
    fn a_provider_destination_holds_its_dial_settings() {
        let snapshot = translate_providers(
            &[keyed_provider("openai", "openai-key", "token")],
            &[k8s_secret("prod", "openai-key", &[("token", b"sk-1")])],
        );

        let dial = dial_of(&snapshot, "openai");
        assert_eq!((dial.host.as_str(), dial.port), ("openai.example.com", 443));
        assert_eq!(dial.path_prefix, "/v1");
        assert!(dial.tls.is_some());
        let (secret, data_key) = credential(dial).unwrap();
        assert_eq!(
            (secret.namespace.as_str(), secret.name.as_str(), data_key),
            ("prod", "openai-key", "token"),
        );
    }

    #[test]
    fn only_the_referenced_key_of_a_credential_secret_travels() {
        let snapshot = translate_providers(
            &[keyed_provider("openai", "keys", "token")],
            &[k8s_secret(
                "prod",
                "keys",
                &[("token", b"sk-1"), ("other", b"sk-2")],
            )],
        );
        assert_eq!(snapshot.secrets.len(), 1);
        assert_eq!(
            snapshot.secrets[&SecretKey::new("prod", "keys")],
            pb::SecretUpsert {
                namespace: "prod".to_string(),
                name: "keys".to_string(),
                r#type: pb::SecretType::Opaque as i32,
                data: HashMap::from([("token".to_string(), b"sk-1".to_vec())]),
            },
        );
    }

    #[test]
    fn providers_that_name_two_keys_of_one_secret_share_one_secret() {
        let snapshot = translate_providers(
            &[
                keyed_provider("openai", "keys", "openai"),
                keyed_provider("anthropic", "keys", "anthropic"),
            ],
            &[k8s_secret(
                "prod",
                "keys",
                &[
                    ("openai", b"sk-1"),
                    ("anthropic", b"sk-2"),
                    ("unused", b"x"),
                ],
            )],
        );
        assert_eq!(snapshot.secrets.len(), 1);
        assert_eq!(
            snapshot.secrets[&SecretKey::new("prod", "keys")].data,
            HashMap::from([
                ("openai".to_string(), b"sk-1".to_vec()),
                ("anthropic".to_string(), b"sk-2".to_vec()),
            ]),
        );
    }

    #[test]
    fn a_provider_travels_without_a_credential_that_is_absent() {
        for secrets in [
            vec![],
            vec![k8s_secret("prod", "openai-key", &[("other", b"sk-1")])],
        ] {
            let snapshot =
                translate_providers(&[keyed_provider("openai", "openai-key", "token")], &secrets);
            assert!(snapshot.secrets.is_empty(), "{secrets:?}");
            assert_eq!(credential(dial_of(&snapshot, "openai")).unwrap().1, "token");
        }
    }

    #[test]
    fn the_ca_of_a_provider_travels_as_a_certificate() {
        let internal = provider(
            "prod",
            "internal",
            serde_json::json!({
                "baseURL": "https://llm.internal",
                "tls": {"ca": {"name": "roots"}},
            }),
        );
        let snapshot = translate_providers(
            &[internal],
            &[k8s_secret("prod", "roots", &[("tls.crt", b"chain")])],
        );
        let secret = &snapshot.secrets[&SecretKey::new("prod", "roots")];
        assert_eq!(secret.r#type, pb::SecretType::Tls as i32);
        assert_eq!(secret.data["tls.crt"], b"chain");
        assert_eq!(secret.data["tls.key"], b"");
    }

    #[test]
    fn a_provider_that_resolve_rejected_is_no_destination() {
        let invalid = provider(
            "prod",
            "broken",
            serde_json::json!({"baseURL": "ftp://broken.example.com"}),
        );
        let snapshot = translate_providers(
            &[keyed_provider("openai", "openai-key", "token"), invalid],
            &[],
        );
        assert_eq!(provider_names(&snapshot), ["openai"]);
    }

    #[test]
    fn a_pool_with_only_providers_gets_a_route() {
        let policy = index_with(
            &[pool_with("prod", "chat", &[], &["openai"])],
            &[],
            &[keyed_provider("openai", "openai-key", "token")],
        );
        let snapshot = translate_on_8080(&policy, &Fleet::default());
        assert_eq!(snapshot.routes.len(), 1);
        assert_eq!(provider_names(&snapshot), ["openai"]);
    }

    #[test]
    fn each_provider_is_its_own_destination() {
        let snapshot = translate_providers(
            &[
                keyed_provider("gpt", "openai-key", "token"),
                keyed_provider("gpt-mini", "openai-key", "token"),
            ],
            &[],
        );
        assert_eq!(provider_names(&snapshot), ["gpt", "gpt-mini"]);
    }

    #[test]
    fn two_calls_over_the_same_providers_give_equal_snapshots() {
        let call = || {
            translate_providers(
                &[
                    keyed_provider("openai", "keys", "openai"),
                    keyed_provider("anthropic", "keys", "anthropic"),
                ],
                &[k8s_secret(
                    "prod",
                    "keys",
                    &[("openai", b"sk-1"), ("anthropic", b"sk-2")],
                )],
            )
        };
        assert_eq!(call(), call());
    }
}

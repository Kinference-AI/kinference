//! From the `gateway` section, the policy snapshot, the fleet's worker sets,
//! the watched `GatewayBackend` objects and the watched Secrets to one
//! snapshot for each configured gateway. Pure: it takes data and returns
//! data.
//!
//! Endpoints and backend references are sorted by name, so that two calls
//! over the same input give equal snapshots and `diff` sends nothing.

pub mod dialable;

use std::collections::{BTreeSet, HashMap};
use std::net::{Ipv4Addr, SocketAddr};

use gateway_cp_proto::v1 as pb;
use gateway_state::{
    BackendKey, BindKey, ExtensionKey, InferencePoolKey, ListenerKey, RouteKey, SecretKey,
};
use kinference_fleet_state::profile::{PickerConfig, PredictorConfig, TokenizeMode};
use kinference_policy::crd::ApiFormat;
use kinference_policy::gateway_backends::GatewayBackendIndex;
use kinference_policy::resolve::{
    POLICY_GROUP, PolicyIndex, ResolvedDestination, ResolvedPool, ResolvedProvider,
    ResolvedWorkerSet,
};
use kinference_policy::secrets::SecretIndex;
use kinference_policy::{PoolId, PoolKey};

use crate::config::{GatewayConfig, GatewayEntry, ListenerEntry, ListenerTlsEntry};
use crate::error::Error;
use crate::snapshot::{GatewayId, Snapshot, parse_gateway_id, split_namespaced, worker_set_key};
use dialable::{credential, dialable};

/// The name of each gateway's selector extension, in the gateway's namespace.
const SELECTOR_NAME: &str = "kinference-selector";
/// The class that `gateway-extension-impls` registers the selector under.
const SELECTOR_CLASS: &str = "kinference_selector";
/// The selector reads the pool of a request from an origin of this kind.
const POOL_KIND: &str = "InferencePool";
/// The API calls that the picker supports.
const API_PATHS: [&str; 3] = [
    "/v1/chat/completions",
    "/v1/messages",
    "/v1/messages/count_tokens",
];
/// The data keys of a `kubernetes.io/tls` Secret.
const TLS_CERT_KEY: &str = "tls.crt";
const TLS_KEY_KEY: &str = "tls.key";

/// One registered worker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Worker {
    pub id: u64,
    pub name: String,
    /// The address that a pick names. `backend` leaves the worker out of
    /// the endpoints when the address is not `ip:port`.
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

/// Which tenants get their own metric label.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum TenantLabels {
    #[default]
    None,
    All,
    Allow(Vec<String>),
}

/// The settings of a pick that hold for every worker set.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct PickSettings {
    pub tokenizer_mount_dir: Option<String>,
    pub tokenizer_warmup: bool,
    pub render_pool_max_idle_per_host: Option<u32>,
    pub body_max_request_bytes: u64,
    pub body_max_total_bytes: u64,
    pub tenant_labels: TenantLabels,
    pub observation_ttl_secs: u64,
}

/// What a gatewayd needs to pick, beside the policy snapshot.
#[derive(Debug, Clone, Default)]
pub struct Fleet {
    /// By the worker set's pool id in this process.
    pub worker_sets: HashMap<PoolId, WorkerSet>,
    /// `None` sends no settings.
    pub pick_settings: Option<PickSettings>,
}

/// Fails on a gateway name that is not `{namespace}/{name}`.
pub fn translate(
    cfg: &GatewayConfig,
    policy: &PolicyIndex,
    fleet: &Fleet,
    backends: &GatewayBackendIndex,
    secrets: &SecretIndex,
) -> Result<HashMap<GatewayId, Snapshot>, Error> {
    cfg.gateways
        .iter()
        .map(|gw| {
            let id = parse_gateway_id(&gw.name)?;
            let snapshot = gateway_snapshot(&id, gw, cfg, policy, fleet, backends, secrets);
            Ok((id, snapshot))
        })
        .collect()
}

/// One bind for each listener port, one listener for each entry, one
/// secret for each usable Secret that a listener or a provider's
/// `GatewayBackend` names, the selector extension, and for each listener
/// whose pool has a destination, one route and the backends of the pool.
/// Each listener's pool also gives the inference pool, its worker sets and
/// their workers.
fn gateway_snapshot(
    id: &GatewayId,
    gw: &GatewayEntry,
    cfg: &GatewayConfig,
    policy: &PolicyIndex,
    fleet: &Fleet,
    backends: &GatewayBackendIndex,
    secrets: &SecretIndex,
) -> Snapshot {
    let mut snapshot = Snapshot {
        pick_settings: fleet.pick_settings.as_ref().map(pick_settings),
        ..Snapshot::default()
    };
    snapshot.extensions.insert(
        ExtensionKey::new(&id.0, SELECTOR_NAME),
        pb::ExtensionUpsert {
            namespace: id.0.clone(),
            name: SELECTOR_NAME.to_string(),
            class: SELECTOR_CLASS.to_string(),
            failure_mode: pb::FailureMode::Closed as i32,
            limits: None,
            // JSON is YAML, and serde_json quotes the value.
            config_yaml: serde_json::json!({ "service": cfg.selector.service }).to_string(),
        },
    );
    for l in &gw.listeners {
        let port = l.port.get();
        let bind = bind_name(id, port);
        // gatewayd rejects a listener whose kind contradicts its bind.
        // `validate` keeps the listeners of one port on one protocol.
        let bind_protocol = match l.tls {
            Some(_) => pb::BindProtocol::Tls,
            None => pb::BindProtocol::Http,
        };
        snapshot
            .binds
            .entry(BindKey::new(&bind))
            .or_insert_with(|| pb::BindUpsert {
                name: bind.clone(),
                address: Ipv4Addr::UNSPECIFIED.to_string(),
                port: u32::from(port),
                bind_protocol: bind_protocol as i32,
            });
        for (ns, name) in l.tls.iter().flat_map(certificate_refs) {
            if let Some(secret) = tls_secret(ns, name, secrets) {
                snapshot.secrets.insert(SecretKey::new(ns, name), secret);
            }
        }
        let listener_key = ListenerKey::new(BindKey::new(&bind), &l.name);
        snapshot.listeners.insert(
            listener_key.clone(),
            pb::ListenerUpsert {
                key: Some(pb::ListenerKey {
                    bind: bind.clone(),
                    name: l.name.clone(),
                }),
                hostname: l.hostname.clone().unwrap_or_default(),
                has_hostname: l.hostname.is_some(),
                tls: l.tls.as_ref().map(|tls| pb::ListenerTls {
                    mode: pb::TlsMode::Terminate as i32,
                    certificate_refs: certificate_refs(tls)
                        .map(|(ns, name)| pb::SecretKey {
                            namespace: ns.to_string(),
                            name: name.to_string(),
                        })
                        .collect(),
                }),
            },
        );

        let Some(pool) = split_namespaced(&l.pool).and_then(|(ns, name)| policy.lookup(ns, name))
        else {
            continue;
        };
        insert_inference_pool(&mut snapshot, pool, fleet);
        // A route without a backend reference names no pool, and the
        // selector would then send a pick across every pool.
        if pool.destinations.is_empty() {
            continue;
        }
        for ws in pool.local_destinations() {
            snapshot
                .backends
                .entry(BackendKey::new(backend_name(ws)))
                .or_insert_with(|| backend(ws, fleet));
        }
        for p in providers(pool) {
            insert_provider(&mut snapshot, p, backends, secrets);
        }
        snapshot.routes.insert(
            RouteKey::new(listener_key, route_name(pool)),
            route(id, &bind, l, pool),
        );
    }
    snapshot
}

/// The `(namespace, name)` of each certificate Secret, in config order.
fn certificate_refs(tls: &ListenerTlsEntry) -> impl Iterator<Item = (&str, &str)> {
    tls.certificate_refs
        .iter()
        .filter_map(|r| split_namespaced(r))
}

/// The secret of one certificate Secret, with `tls.crt` and `tls.key` only.
/// A Secret without `tls.key` travels with an empty key, and gatewayd then
/// holds its listener inactive.
///
/// `None` for an absent Secret and for one without a UTF-8 chain. gatewayd
/// rejects the whole update that holds such a secret, and it holds a
/// listener inactive until the listener's secret arrives.
fn tls_secret(ns: &str, name: &str, secrets: &SecretIndex) -> Option<pb::SecretUpsert> {
    let data = secrets.get(ns, name)?;
    let cert = data.get(TLS_CERT_KEY).filter(|cert| !cert.is_empty())?;
    let key = data.get(TLS_KEY_KEY).unwrap_or_default();
    std::str::from_utf8(cert).ok()?;
    std::str::from_utf8(key).ok()?;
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

/// The colon keeps a bind name apart from a listener that is named after
/// a port.
fn bind_name(id: &GatewayId, port: u16) -> String {
    format!("{}/{}:{port}", id.0, id.1)
}

fn route_name(pool: &ResolvedPool) -> String {
    format!("{}/{}", pool.namespace, pool.name)
}

/// Three segments, so the name can't equal the `{namespace}/{name}` key of
/// a provider's backend.
fn backend_name(ws: &ResolvedWorkerSet) -> String {
    format!("workerset/{}/{}", ws.namespace, ws.name)
}

fn providers(pool: &ResolvedPool) -> impl Iterator<Item = &ResolvedProvider> {
    pool.destinations
        .iter()
        .filter_map(ResolvedDestination::as_provider)
}

/// The key that the selector joins from a provider pick: the namespace and
/// the name of the provider's `GatewayBackend`.
fn provider_key(p: &ResolvedProvider) -> String {
    format!("{}/{}", p.backend_ref.namespace, p.backend_ref.name)
}

/// The dialable backend of `p`'s `GatewayBackend`, and the secrets that the
/// `GatewayBackend` names. An absent or invalid `GatewayBackend` gives
/// nothing.
///
/// A backend travels without a secret that is absent. gatewayd then fails
/// the dial until the secret arrives.
fn insert_provider(
    snapshot: &mut Snapshot,
    p: &ResolvedProvider,
    backends: &GatewayBackendIndex,
    secrets: &SecretIndex,
) {
    let name = provider_key(p);
    let key = BackendKey::new(&name);
    if snapshot.backends.contains_key(&key) {
        return;
    }
    let ns = &p.backend_ref.namespace;
    let Some(object) = backends.get(ns, &p.backend_ref.name) else {
        return;
    };
    let Ok(dialable) = dialable(ns, &object.spec) else {
        return;
    };
    if let Some(ca) = dialable.tls.as_ref().and_then(|tls| tls.ca.as_ref())
        && let Some(secret) = tls_secret(&ca.namespace, &ca.name, secrets)
    {
        snapshot
            .secrets
            .insert(SecretKey::new(&ca.namespace, &ca.name), secret);
    }
    if let Some((secret, data_key)) = credential(&dialable) {
        insert_credential(snapshot, secret, data_key, secrets);
    }
    snapshot.backends.insert(
        key,
        pb::BackendUpsert {
            name,
            kind: Some(pb::backend_upsert::Kind::Dialable(dialable)),
        },
    );
}

/// Adds one data key of a Secret to the snapshot's opaque secret. Only the
/// referenced key travels, and several backends may name several keys of
/// one Secret, so the keys merge.
///
/// A secret has one shape on the stream. A Secret that a listener or a CA
/// reference also names travels as a certificate, and its credential does
/// not travel.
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
        backend: Some(pb::BackendKey {
            name: provider_key(p),
        }),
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

fn pick_settings(s: &PickSettings) -> pb::PickSettingsUpsert {
    let (mode, allow) = match &s.tenant_labels {
        TenantLabels::None => (pb::TenantLabelMode::None, Vec::new()),
        TenantLabels::All => (pb::TenantLabelMode::All, Vec::new()),
        TenantLabels::Allow(tenants) => (pb::TenantLabelMode::Allow, tenants.clone()),
    };
    pb::PickSettingsUpsert {
        tokenizer_mount_dir: s.tokenizer_mount_dir.clone(),
        tokenizer_warmup: s.tokenizer_warmup,
        render_pool_max_idle_per_host: s.render_pool_max_idle_per_host,
        body_max_request_bytes: s.body_max_request_bytes,
        body_max_total_bytes: s.body_max_total_bytes,
        // Kinference's config names no tenant header.
        tenant_header: None,
        tenant_label_mode: mode as i32,
        tenant_label_allow: allow,
        observation_ttl_secs: s.observation_ttl_secs,
    }
}

/// A worker set without a registered worker gets a backend with no
/// endpoints.
fn backend(ws: &ResolvedWorkerSet, fleet: &Fleet) -> pb::BackendUpsert {
    let mut endpoints: Vec<pb::Endpoint> = fleet
        .worker_sets
        .get(&ws.pool_id)
        .into_iter()
        .flat_map(|set| &set.workers)
        .filter_map(|w| {
            let addr: SocketAddr = w.score_addr.parse().ok()?;
            Some(pb::Endpoint {
                name: w.name.clone(),
                address: addr.ip().to_string(),
                port: u32::from(addr.port()),
            })
        })
        .collect();
    endpoints.sort_by(|a, b| a.name.cmp(&b.name));
    pb::BackendUpsert {
        name: backend_name(ws),
        kind: Some(pb::backend_upsert::Kind::EndpointSet(pb::EndpointSet {
            endpoints,
            protocol: pb::BackendProtocol::Http1 as i32,
        })),
    }
}

/// The route of one listener: the listener's hostname on each API path, the
/// selector extension, and every destination of `pool` with the pool as its
/// origin. A provider is listed whether or not its backend travels, and
/// gatewayd fails a pick of a provider without one.
fn route(
    id: &GatewayId,
    bind: &str,
    l: &ListenerEntry,
    pool: &ResolvedPool,
) -> pb::HttpRouteUpsert {
    let matches = API_PATHS
        .iter()
        .map(|path| pb::HttpMatch {
            host: l.hostname.clone().unwrap_or_default(),
            has_host: l.hostname.is_some(),
            path: Some(pb::PathMatch {
                kind: pb::PathMatchKind::Exact as i32,
                value: (*path).to_string(),
            }),
            ..Default::default()
        })
        .collect();
    // Two providers may name one `GatewayBackend`.
    let names: BTreeSet<String> = pool
        .local_destinations()
        .map(backend_name)
        .chain(providers(pool).map(provider_key))
        .collect();
    let backend_refs = names
        .into_iter()
        .map(|name| pb::BackendRef {
            name,
            weight: 1,
            origin: Some(pb::BackendOrigin {
                group: POLICY_GROUP.to_string(),
                kind: POOL_KIND.to_string(),
                namespace: pool.namespace.clone(),
                name: pool.name.clone(),
            }),
        })
        .collect();
    pb::HttpRouteUpsert {
        key: Some(pb::RouteKey {
            bind: bind.to_string(),
            listener: l.name.clone(),
            name: route_name(pool),
        }),
        matches,
        backend_refs,
        filters: vec![pb::HttpFilter {
            kind: Some(pb::http_filter::Kind::ExtensionRef(pb::ExtensionRef {
                name: SELECTOR_NAME.to_string(),
                namespace: id.0.clone(),
            })),
        }],
        inference_pool: None,
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU16;
    use std::sync::Arc;

    use k8s_openapi::api::core::v1::Secret;

    use super::*;
    use crate::config::SelectorConfig;
    use crate::fixtures::{
        gateway_backend, index, index_with, pool, pool_with, provider, secret as k8s_secret,
        worker_set,
    };
    use kinference_policy::crd::GatewayBackend;

    fn listener(name: &str, port: u16, hostname: Option<&str>) -> ListenerEntry {
        ListenerEntry {
            name: name.to_string(),
            port: NonZeroU16::new(port).unwrap(),
            hostname: hostname.map(str::to_string),
            tls: None,
            pool: "prod/chat".to_string(),
        }
    }

    /// `translate` over an empty policy snapshot and no workers.
    fn translate_cfg(cfg: &GatewayConfig) -> Result<HashMap<GatewayId, Snapshot>, Error> {
        translate(
            cfg,
            &PolicyIndex::listed_empty(),
            &Fleet::default(),
            &GatewayBackendIndex::listed_empty(),
            &SecretIndex::listed_empty(),
        )
    }

    fn tls_listener(name: &str, port: u16, refs: &[&str]) -> ListenerEntry {
        ListenerEntry {
            tls: Some(ListenerTlsEntry {
                certificate_refs: refs.iter().map(|r| (*r).to_string()).collect(),
            }),
            ..listener(name, port, Some("llm.example.com"))
        }
    }

    /// `translate` over one gateway, `edge/llm`, an empty policy snapshot
    /// and `secrets`.
    fn translate_tls(listeners: Vec<ListenerEntry>, secrets: &[Arc<Secret>]) -> Snapshot {
        let mut world = translate(
            &cfg(&[("edge/llm", listeners)]),
            &PolicyIndex::listed_empty(),
            &Fleet::default(),
            &GatewayBackendIndex::listed_empty(),
            &SecretIndex::build(secrets),
        )
        .unwrap();
        world.remove(&id("edge", "llm")).unwrap()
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
            pick_settings: Some(PickSettings::default()),
        }
    }

    fn endpoints(snapshot: &Snapshot, backend: &str) -> Vec<(String, String, u32)> {
        let upsert = &snapshot.backends[&BackendKey::new(backend)];
        let Some(pb::backend_upsert::Kind::EndpointSet(set)) = &upsert.kind else {
            panic!("expected an endpoint set: {upsert:?}");
        };
        assert_eq!(set.protocol, pb::BackendProtocol::Http1 as i32);
        set.endpoints
            .iter()
            .map(|e| (e.name.clone(), e.address.clone(), e.port))
            .collect()
    }

    fn cfg(gateways: &[(&str, Vec<ListenerEntry>)]) -> GatewayConfig {
        GatewayConfig {
            gateways: gateways
                .iter()
                .map(|(name, listeners)| GatewayEntry {
                    name: (*name).to_string(),
                    listeners: listeners.clone(),
                })
                .collect(),
            selector: SelectorConfig {
                service: "kinference.kinference.svc:50051".to_string(),
            },
            ..GatewayConfig::default()
        }
    }

    fn id(ns: &str, name: &str) -> GatewayId {
        (ns.to_string(), name.to_string())
    }

    fn listener_key(bind: &str, name: &str) -> ListenerKey {
        ListenerKey::new(BindKey::new(bind), name)
    }

    #[test]
    fn a_gateway_without_listeners_gets_an_empty_snapshot() {
        let world = translate_cfg(&cfg(&[("edge/llm", vec![]), ("edge/batch", vec![])])).unwrap();
        assert_eq!(world.len(), 2);
        let snapshot = &world[&id("edge", "llm")];
        assert_eq!(
            snapshot,
            &Snapshot {
                extensions: snapshot.extensions.clone(),
                ..Snapshot::default()
            },
        );
    }

    #[test]
    fn each_gateway_gets_the_selector_extension_in_its_namespace() {
        let world = translate_cfg(&cfg(&[("edge/llm", vec![])])).unwrap();
        let snapshot = &world[&id("edge", "llm")];
        assert_eq!(snapshot.extensions.len(), 1);
        let ext = &snapshot.extensions[&ExtensionKey::new("edge", "kinference-selector")];
        assert_eq!(ext.namespace, "edge");
        assert_eq!(ext.name, "kinference-selector");
        assert_eq!(ext.class, "kinference_selector");
        let config: serde_json::Value = serde_json::from_str(&ext.config_yaml).unwrap();
        assert_eq!(
            config,
            serde_json::json!({"service": "kinference.kinference.svc:50051"}),
        );
    }

    #[test]
    fn a_listener_gives_one_route_for_its_hostname_and_pool() {
        let a = PoolId::from_raw(1);
        let b = PoolId::from_raw(2);
        let policy = index(
            &[pool("prod", "chat", &["b", "a"])],
            &[worker_set("prod", "a", a), worker_set("prod", "b", b)],
        );
        let world = translate(
            &cfg(&[(
                "edge/llm",
                vec![listener("http", 8080, Some("llm.example.com"))],
            )]),
            &policy,
            &Fleet::default(),
            &GatewayBackendIndex::listed_empty(),
            &SecretIndex::listed_empty(),
        )
        .unwrap();
        let snapshot = &world[&id("edge", "llm")];

        assert_eq!(snapshot.routes.len(), 1);
        let route =
            &snapshot.routes[&RouteKey::new(listener_key("edge/llm:8080", "http"), "prod/chat")];
        assert_eq!(
            route.key,
            Some(pb::RouteKey {
                bind: "edge/llm:8080".to_string(),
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
                ("llm.example.com", true, exact, "/v1/chat/completions"),
                ("llm.example.com", true, exact, "/v1/messages"),
                ("llm.example.com", true, exact, "/v1/messages/count_tokens"),
            ],
        );
        let origin = pb::BackendOrigin {
            group: "kinference.buoyant.io".to_string(),
            kind: "InferencePool".to_string(),
            namespace: "prod".to_string(),
            name: "chat".to_string(),
        };
        assert_eq!(
            route.backend_refs,
            [
                pb::BackendRef {
                    name: "workerset/prod/a".to_string(),
                    weight: 1,
                    origin: Some(origin.clone()),
                },
                pb::BackendRef {
                    name: "workerset/prod/b".to_string(),
                    weight: 1,
                    origin: Some(origin),
                },
            ],
        );
        assert_eq!(
            route.filters,
            [pb::HttpFilter {
                kind: Some(pb::http_filter::Kind::ExtensionRef(pb::ExtensionRef {
                    name: "kinference-selector".to_string(),
                    namespace: "edge".to_string(),
                })),
            }],
        );
    }

    #[test]
    fn a_route_without_a_hostname_matches_every_host() {
        let policy = index(
            &[pool("prod", "chat", &["a"])],
            &[worker_set("prod", "a", PoolId::from_raw(1))],
        );
        let world = translate(
            &cfg(&[("edge/llm", vec![listener("http", 8080, None)])]),
            &policy,
            &Fleet::default(),
            &GatewayBackendIndex::listed_empty(),
            &SecretIndex::listed_empty(),
        )
        .unwrap();
        let route = world[&id("edge", "llm")].routes.values().next().unwrap();
        assert!(
            route
                .matches
                .iter()
                .all(|m| !m.has_host && m.host.is_empty())
        );
    }

    #[test]
    fn a_worker_set_gives_one_backend_with_its_workers_sorted_by_name() {
        let a = PoolId::from_raw(1);
        let policy = index(
            &[pool("prod", "chat", &["a", "empty"])],
            &[
                worker_set("prod", "a", a),
                worker_set("prod", "empty", PoolId::from_raw(2)),
            ],
        );
        let workers = fleet(vec![(
            a,
            "a",
            vec![
                worker(2, "pod-b", "10.0.0.2:8000"),
                worker(1, "pod-a", "10.0.0.1:8000"),
                worker(3, "pod-c", "vllm.example.com:8000"),
            ],
        )]);
        let world = translate(
            &cfg(&[("edge/llm", vec![listener("http", 8080, None)])]),
            &policy,
            &workers,
            &GatewayBackendIndex::listed_empty(),
            &SecretIndex::listed_empty(),
        )
        .unwrap();
        let snapshot = &world[&id("edge", "llm")];

        assert_eq!(snapshot.backends.len(), 2);
        assert_eq!(
            endpoints(snapshot, "workerset/prod/a"),
            [
                ("pod-a".to_string(), "10.0.0.1".to_string(), 8000),
                ("pod-b".to_string(), "10.0.0.2".to_string(), 8000),
            ],
        );
        assert!(endpoints(snapshot, "workerset/prod/empty").is_empty());
    }

    /// A gateway gets the inference pools that its listeners name, the worker
    /// sets of those pools and the workers of those worker sets.
    #[test]
    fn a_gateway_gets_the_fleet_state_of_its_own_pools() {
        let (a, b) = (PoolId::from_raw(1), PoolId::from_raw(2));
        let policy = index(
            &[pool("prod", "chat", &["a"]), pool("prod", "batch", &["b"])],
            &[worker_set("prod", "a", a), worker_set("prod", "b", b)],
        );
        let fleet = fleet(vec![
            (a, "a", vec![worker(1, "pod-a", "10.0.0.1:8000")]),
            (b, "b", vec![worker(2, "pod-b", "10.0.0.2:8000")]),
        ]);
        let batch = ListenerEntry {
            pool: "prod/batch".to_string(),
            ..listener("http", 8080, None)
        };
        let world = translate(
            &cfg(&[
                ("edge/llm", vec![listener("http", 8080, None)]),
                ("edge/batch", vec![batch]),
            ]),
            &policy,
            &fleet,
            &GatewayBackendIndex::listed_empty(),
            &SecretIndex::listed_empty(),
        )
        .unwrap();

        let llm = &world[&id("edge", "llm")];
        let key = PoolKey::namespaced("prod", "a");
        assert_eq!(llm.worker_sets.keys().collect::<Vec<_>>(), [&key]);
        assert_eq!(llm.workers.keys().collect::<Vec<_>>(), [&1]);
        assert!(llm.pick_settings.is_some());
        let set = &llm.worker_sets[&key];
        assert_eq!(set.service_name, "a");
        assert_eq!(set.tokenize_mode, pb::TokenizeMode::Render as i32);
        let worker = &llm.workers[&1];
        assert_eq!(worker.worker_set, Some(worker_set_key(&key)));
        assert_eq!(worker.models[0].context_length, Some(4096));
        assert_eq!(worker.block_size, Some(32));

        let [pool] = llm.inference_pools.values().collect::<Vec<_>>()[..] else {
            panic!("one inference pool: {:?}", llm.inference_pools);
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

        let batch = &world[&id("edge", "batch")];
        assert_eq!(batch.workers.keys().collect::<Vec<_>>(), [&2]);
    }

    /// A destination whose worker set the fleet lacks is left out of the
    /// inference pool.
    #[test]
    fn an_inference_pool_leaves_out_a_worker_set_without_a_pool() {
        let policy = index(
            &[pool("prod", "chat", &["a"])],
            &[worker_set("prod", "a", PoolId::from_raw(1))],
        );
        let world = translate(
            &cfg(&[("edge/llm", vec![listener("http", 8080, None)])]),
            &policy,
            &Fleet::default(),
            &GatewayBackendIndex::listed_empty(),
            &SecretIndex::listed_empty(),
        )
        .unwrap();
        let snapshot = &world[&id("edge", "llm")];

        let pool = &snapshot.inference_pools[&InferencePoolKey::new("prod", "chat")];
        assert!(pool.destinations.is_empty());
        assert!(snapshot.worker_sets.is_empty());
        assert!(snapshot.pick_settings.is_none());
    }

    #[test]
    fn listeners_that_share_a_pool_share_its_backends() {
        let policy = index(
            &[pool("prod", "chat", &["a"])],
            &[worker_set("prod", "a", PoolId::from_raw(1))],
        );
        let world = translate(
            &cfg(&[(
                "edge/llm",
                vec![
                    listener("a", 8080, Some("a.example.com")),
                    listener("b", 8080, Some("b.example.com")),
                ],
            )]),
            &policy,
            &Fleet::default(),
            &GatewayBackendIndex::listed_empty(),
            &SecretIndex::listed_empty(),
        )
        .unwrap();
        let snapshot = &world[&id("edge", "llm")];
        assert_eq!(snapshot.routes.len(), 2);
        assert_eq!(snapshot.backends.len(), 1);
    }

    #[test]
    fn a_pool_that_is_unknown_or_has_no_destination_gives_no_route() {
        // `prod/chat` lists a worker set that does not exist.
        for policy in [
            PolicyIndex::listed_empty(),
            index(&[pool("prod", "chat", &["gone"])], &[]),
        ] {
            let world = translate(
                &cfg(&[("edge/llm", vec![listener("http", 8080, None)])]),
                &policy,
                &Fleet::default(),
                &GatewayBackendIndex::listed_empty(),
                &SecretIndex::listed_empty(),
            )
            .unwrap();
            let snapshot = &world[&id("edge", "llm")];
            assert_eq!(snapshot.listeners.len(), 1);
            assert!(snapshot.routes.is_empty());
            assert!(snapshot.backends.is_empty());
        }
    }

    #[test]
    fn a_malformed_gateway_name_is_an_error() {
        assert_eq!(
            translate_cfg(&cfg(&[("llm", vec![])])),
            Err(Error::GatewayName("llm".to_string())),
        );
    }

    #[test]
    fn a_listener_gives_one_bind_and_one_listener() {
        let world = translate_cfg(&cfg(&[(
            "edge/llm",
            vec![listener("http", 8080, Some("llm.example.com"))],
        )]))
        .unwrap();
        let snapshot = &world[&id("edge", "llm")];

        assert_eq!(snapshot.binds.len(), 1);
        assert_eq!(
            snapshot.binds.get(&BindKey::new("edge/llm:8080")),
            Some(&pb::BindUpsert {
                name: "edge/llm:8080".to_string(),
                address: "0.0.0.0".to_string(),
                port: 8080,
                bind_protocol: pb::BindProtocol::Http as i32,
            }),
        );
        assert_eq!(snapshot.listeners.len(), 1);
        assert_eq!(
            snapshot
                .listeners
                .get(&listener_key("edge/llm:8080", "http")),
            Some(&pb::ListenerUpsert {
                key: Some(pb::ListenerKey {
                    bind: "edge/llm:8080".to_string(),
                    name: "http".to_string(),
                }),
                hostname: "llm.example.com".to_string(),
                has_hostname: true,
                tls: None,
            }),
        );
        assert!(snapshot.routes.is_empty());
    }

    #[test]
    fn listeners_on_one_port_share_one_bind() {
        let world = translate_cfg(&cfg(&[(
            "edge/llm",
            vec![
                listener("a", 8080, Some("a.example.com")),
                listener("b", 8080, Some("b.example.com")),
                listener("c", 8081, Some("a.example.com")),
            ],
        )]))
        .unwrap();
        let snapshot = &world[&id("edge", "llm")];

        assert_eq!(snapshot.binds.len(), 2);
        assert_eq!(snapshot.listeners.len(), 3);
        for (bind, name) in [
            ("edge/llm:8080", "a"),
            ("edge/llm:8080", "b"),
            ("edge/llm:8081", "c"),
        ] {
            assert!(
                snapshot.listeners.contains_key(&listener_key(bind, name)),
                "{bind} {name}",
            );
        }
    }

    #[test]
    fn a_listener_without_a_hostname_has_no_hostname() {
        let world =
            translate_cfg(&cfg(&[("edge/llm", vec![listener("http", 8080, None)])])).unwrap();
        let l = &world[&id("edge", "llm")].listeners[&listener_key("edge/llm:8080", "http")];
        assert!(!l.has_hostname);
        assert!(l.hostname.is_empty());
    }

    #[test]
    fn two_gateways_on_one_port_each_get_their_own_bind() {
        let world = translate_cfg(&cfg(&[
            ("edge/llm", vec![listener("http", 8080, None)]),
            ("edge/batch", vec![listener("http", 8080, None)]),
        ]))
        .unwrap();
        assert!(
            world[&id("edge", "llm")]
                .binds
                .contains_key(&BindKey::new("edge/llm:8080"))
        );
        assert!(
            world[&id("edge", "batch")]
                .binds
                .contains_key(&BindKey::new("edge/batch:8080"))
        );
    }

    #[test]
    fn a_tls_listener_gives_a_tls_bind_a_terminating_listener_and_its_secret() {
        let snapshot = translate_tls(
            vec![tls_listener("https", 443, &["edge/llm-cert"])],
            &[k8s_secret(
                "edge",
                "llm-cert",
                &[
                    ("tls.crt", b"chain"),
                    ("tls.key", b"key"),
                    ("ca.crt", b"ca"),
                ],
            )],
        );

        let bind = &snapshot.binds[&BindKey::new("edge/llm:443")];
        assert_eq!(bind.bind_protocol, pb::BindProtocol::Tls as i32);
        let l = &snapshot.listeners[&listener_key("edge/llm:443", "https")];
        assert_eq!(
            l.tls,
            Some(pb::ListenerTls {
                mode: pb::TlsMode::Terminate as i32,
                certificate_refs: vec![pb::SecretKey {
                    namespace: "edge".to_string(),
                    name: "llm-cert".to_string(),
                }],
            }),
        );
        assert_eq!(snapshot.secrets.len(), 1);
        assert_eq!(
            snapshot.secrets[&SecretKey::new("edge", "llm-cert")],
            pb::SecretUpsert {
                namespace: "edge".to_string(),
                name: "llm-cert".to_string(),
                r#type: pb::SecretType::Tls as i32,
                data: HashMap::from([
                    ("tls.crt".to_string(), b"chain".to_vec()),
                    ("tls.key".to_string(), b"key".to_vec()),
                ]),
            },
        );
    }

    #[test]
    fn certificate_refs_keep_the_order_of_the_config() {
        let snapshot = translate_tls(vec![tls_listener("https", 443, &["prod/b", "edge/a"])], &[]);
        let tls = snapshot.listeners[&listener_key("edge/llm:443", "https")]
            .tls
            .clone()
            .unwrap();
        let refs: Vec<(&str, &str)> = tls
            .certificate_refs
            .iter()
            .map(|r| (r.namespace.as_str(), r.name.as_str()))
            .collect();
        assert_eq!(refs, [("prod", "b"), ("edge", "a")]);
    }

    #[test]
    fn listeners_that_name_one_secret_share_it() {
        let snapshot = translate_tls(
            vec![
                tls_listener("a", 443, &["edge/llm-cert"]),
                ListenerEntry {
                    hostname: Some("b.example.com".to_string()),
                    ..tls_listener("b", 443, &["edge/llm-cert"])
                },
            ],
            &[k8s_secret("edge", "llm-cert", &[("tls.crt", b"chain")])],
        );
        assert_eq!(snapshot.listeners.len(), 2);
        assert_eq!(snapshot.secrets.len(), 1);
    }

    #[test]
    fn a_secret_without_a_key_travels_with_an_empty_key() {
        let snapshot = translate_tls(
            vec![tls_listener("https", 443, &["edge/llm-cert"])],
            &[k8s_secret("edge", "llm-cert", &[("tls.crt", b"chain")])],
        );
        let secret = &snapshot.secrets[&SecretKey::new("edge", "llm-cert")];
        assert_eq!(secret.data["tls.key"], b"");
    }

    #[test]
    fn a_secret_that_is_absent_or_has_no_usable_chain_is_not_sent() {
        for secrets in [
            vec![],
            vec![k8s_secret("edge", "llm-cert", &[("tls.key", b"key")])],
            vec![k8s_secret("edge", "llm-cert", &[("tls.crt", b"")])],
            vec![k8s_secret("edge", "llm-cert", &[("tls.crt", b"\xff")])],
            vec![k8s_secret(
                "edge",
                "llm-cert",
                &[("tls.crt", b"chain"), ("tls.key", b"\xff")],
            )],
        ] {
            let snapshot = translate_tls(
                vec![tls_listener("https", 443, &["edge/llm-cert"])],
                &secrets,
            );
            assert!(snapshot.secrets.is_empty(), "{secrets:?}");
            let l = &snapshot.listeners[&listener_key("edge/llm:443", "https")];
            assert!(l.tls.is_some());
        }
    }

    #[test]
    fn a_secret_that_no_listener_names_is_not_sent() {
        let secrets = [k8s_secret("edge", "llm-cert", &[("tls.crt", b"chain")])];
        let snapshot = translate_tls(vec![listener("http", 8080, None)], &secrets);
        assert!(snapshot.secrets.is_empty());
        let l = &snapshot.listeners[&listener_key("edge/llm:8080", "http")];
        assert_eq!(l.tls, None);
    }

    const API_KEY: &str = "ApiKey";

    /// A `GatewayBackend` at `https://{name}.example.com` that spends the
    /// data key `key` of the Secret `secret`.
    fn keyed_backend(name: &str, secret: &str, key: &str) -> Arc<GatewayBackend> {
        gateway_backend(
            "prod",
            name,
            serde_json::json!({
                "baseURL": format!("https://{name}.example.com/v1"),
                "auth": {"type": API_KEY, "apiKey": {"secretRef": {"name": secret, "key": key}}},
            }),
        )
    }

    /// `translate` over one HTTP listener of `edge/llm` whose pool
    /// `prod/chat` lists the worker set `a` and `providers`. Each provider
    /// is a `(name, backend)` pair.
    fn translate_providers(
        listeners: Vec<ListenerEntry>,
        providers: &[(&str, &str)],
        backends: &[Arc<GatewayBackend>],
        secrets: &[Arc<Secret>],
    ) -> Snapshot {
        let names: Vec<&str> = providers.iter().map(|(name, _)| *name).collect();
        let objects: Vec<_> = providers
            .iter()
            .map(|(name, backend)| provider("prod", name, backend))
            .collect();
        let policy = index_with(
            &[pool_with("prod", "chat", &["a"], &names)],
            &[worker_set("prod", "a", PoolId::from_raw(1))],
            &objects,
        );
        let mut world = translate(
            &cfg(&[("edge/llm", listeners)]),
            &policy,
            &Fleet::default(),
            &GatewayBackendIndex::build(backends),
            &SecretIndex::build(secrets),
        )
        .unwrap();
        world.remove(&id("edge", "llm")).unwrap()
    }

    fn http() -> Vec<ListenerEntry> {
        vec![listener("http", 8080, None)]
    }

    fn dialable_of<'a>(snapshot: &'a Snapshot, backend: &str) -> &'a pb::Dialable {
        let upsert = &snapshot.backends[&BackendKey::new(backend)];
        assert_eq!(upsert.name, backend);
        let Some(pb::backend_upsert::Kind::Dialable(d)) = &upsert.kind else {
            panic!("expected a dialable backend: {upsert:?}");
        };
        d
    }

    fn backend_refs(snapshot: &Snapshot) -> Vec<&str> {
        let route = snapshot.routes.values().next().expect("a route");
        route.backend_refs.iter().map(|r| r.name.as_str()).collect()
    }

    #[test]
    fn a_provider_gives_a_dialable_backend_under_the_key_of_its_gateway_backend() {
        let snapshot = translate_providers(
            http(),
            &[("gpt", "openai")],
            &[keyed_backend("openai", "openai-key", "token")],
            &[k8s_secret("prod", "openai-key", &[("token", b"sk-1")])],
        );

        let d = dialable_of(&snapshot, "prod/openai");
        assert_eq!((d.host.as_str(), d.port), ("openai.example.com", 443));
        assert_eq!(d.path_prefix, "/v1");
        assert!(d.tls.is_some());
        assert_eq!(snapshot.backends.len(), 2);

        let route = snapshot.routes.values().next().unwrap();
        let origin = Some(pb::BackendOrigin {
            group: "kinference.buoyant.io".to_string(),
            kind: "InferencePool".to_string(),
            namespace: "prod".to_string(),
            name: "chat".to_string(),
        });
        assert_eq!(
            route.backend_refs,
            [
                pb::BackendRef {
                    name: "prod/openai".to_string(),
                    weight: 1,
                    origin: origin.clone(),
                },
                pb::BackendRef {
                    name: "workerset/prod/a".to_string(),
                    weight: 1,
                    origin,
                },
            ],
        );
    }

    #[test]
    fn only_the_referenced_key_of_a_credential_secret_travels() {
        let snapshot = translate_providers(
            http(),
            &[("gpt", "openai")],
            &[keyed_backend("openai", "keys", "token")],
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
    fn backends_that_name_two_keys_of_one_secret_share_one_secret() {
        let snapshot = translate_providers(
            http(),
            &[("gpt", "openai"), ("claude", "anthropic")],
            &[
                keyed_backend("openai", "keys", "openai"),
                keyed_backend("anthropic", "keys", "anthropic"),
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
    fn a_backend_travels_without_a_credential_that_is_absent() {
        for secrets in [
            vec![],
            vec![k8s_secret("prod", "openai-key", &[("other", b"sk-1")])],
        ] {
            let snapshot = translate_providers(
                http(),
                &[("gpt", "openai")],
                &[keyed_backend("openai", "openai-key", "token")],
                &secrets,
            );
            assert!(snapshot.secrets.is_empty(), "{secrets:?}");
            assert_eq!(
                credential(dialable_of(&snapshot, "prod/openai")).unwrap().1,
                "token"
            );
        }
    }

    #[test]
    fn the_ca_of_a_gateway_backend_travels_as_a_certificate() {
        let backend = gateway_backend(
            "prod",
            "internal",
            serde_json::json!({
                "baseURL": "https://llm.internal",
                "tls": {"ca": {"name": "roots"}},
            }),
        );
        let snapshot = translate_providers(
            http(),
            &[("gpt", "internal")],
            &[backend],
            &[k8s_secret("prod", "roots", &[("tls.crt", b"chain")])],
        );
        let secret = &snapshot.secrets[&SecretKey::new("prod", "roots")];
        assert_eq!(secret.r#type, pb::SecretType::Tls as i32);
        assert_eq!(secret.data["tls.crt"], b"chain");
        assert_eq!(secret.data["tls.key"], b"");
    }

    #[test]
    fn a_secret_named_as_a_certificate_and_as_a_credential_travels_as_a_certificate() {
        let secrets = [k8s_secret(
            "prod",
            "shared",
            &[
                ("tls.crt", b"chain"),
                ("tls.key", b"key"),
                ("token", b"sk-1"),
            ],
        )];
        let plain = listener("http", 8080, Some("a.example.com"));
        let tls = tls_listener("https", 443, &["prod/shared"]);
        // The provider's credential is inserted before and after the
        // listener's certificate.
        for listeners in [vec![plain.clone(), tls.clone()], vec![tls, plain]] {
            let snapshot = translate_providers(
                listeners,
                &[("gpt", "openai")],
                &[keyed_backend("openai", "shared", "token")],
                &secrets,
            );
            let secret = &snapshot.secrets[&SecretKey::new("prod", "shared")];
            assert_eq!(secret.r#type, pb::SecretType::Tls as i32);
            assert!(!secret.data.contains_key("token"));
            assert!(
                snapshot
                    .backends
                    .contains_key(&BackendKey::new("prod/openai"))
            );
        }
    }

    #[test]
    fn an_absent_or_invalid_gateway_backend_gives_a_reference_and_no_backend() {
        let invalid = gateway_backend(
            "prod",
            "openai",
            serde_json::json!({"baseURL": "ftp://openai.example.com"}),
        );
        for backends in [vec![], vec![invalid]] {
            let snapshot = translate_providers(http(), &[("gpt", "openai")], &backends, &[]);
            assert_eq!(backend_refs(&snapshot), ["prod/openai", "workerset/prod/a"]);
            assert!(
                !snapshot
                    .backends
                    .contains_key(&BackendKey::new("prod/openai"))
            );
            assert!(snapshot.secrets.is_empty());
        }
    }

    #[test]
    fn a_pool_with_only_providers_gets_a_route() {
        let policy = index_with(
            &[pool_with("prod", "chat", &[], &["gpt"])],
            &[],
            &[provider("prod", "gpt", "openai")],
        );
        let world = translate(
            &cfg(&[("edge/llm", http())]),
            &policy,
            &Fleet::default(),
            &GatewayBackendIndex::build(&[keyed_backend("openai", "openai-key", "token")]),
            &SecretIndex::listed_empty(),
        )
        .unwrap();
        let snapshot = &world[&id("edge", "llm")];
        assert_eq!(backend_refs(snapshot), ["prod/openai"]);
        assert_eq!(snapshot.backends.len(), 1);
    }

    #[test]
    fn providers_that_name_one_gateway_backend_share_its_backend() {
        let snapshot = translate_providers(
            http(),
            &[("gpt", "openai"), ("gpt-mini", "openai")],
            &[keyed_backend("openai", "openai-key", "token")],
            &[],
        );
        assert_eq!(backend_refs(&snapshot), ["prod/openai", "workerset/prod/a"]);
        assert_eq!(snapshot.backends.len(), 2);
    }

    #[test]
    fn two_calls_over_the_same_providers_give_equal_snapshots() {
        let call = || {
            translate_providers(
                http(),
                &[("gpt", "openai"), ("claude", "anthropic")],
                &[
                    keyed_backend("openai", "keys", "openai"),
                    keyed_backend("anthropic", "keys", "anthropic"),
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

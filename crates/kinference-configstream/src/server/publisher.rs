//! The publisher: builds every gateway's snapshot again on each change of
//! the policy snapshot, of the set of worker sets, of a worker, of a watched
//! `GatewayBackend` or of a watched Secret, and publishes it.
//!
//! The first publish waits until the policy snapshot, the `GatewayBackend`
//! objects and the Secrets are listed and discovery has listed the workers
//! of every configured pool. After that, every change publishes at once.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use gateway_cp_proto::v1 as pb;
use gateway_state::{BackendKey, SecretKey};
use kinference_fleet_state::pool::{PoolMap, PoolRegistry};
use kinference_fleet_state::samples::MetricsRegistry;
use kinference_fleet_state::workers::Membership;
use kinference_policy::backend;
use kinference_policy::gateway_backends::{GatewayBackendIndex, GatewayBackendStore};
use kinference_policy::resolve::{PolicyIndex, ResolvedPool, UnresolvedReason};
use kinference_policy::secrets::SecretStore;
use kinference_policy::store::PolicyStore;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::ServerState;
use crate::config::GatewayConfig;
use crate::snapshot::{GatewayId, Snapshot, parse_gateway_id, split_namespaced};
use crate::translate::dialable::credential;
use crate::translate::{Fleet, PickSettings, Worker, WorkerSet, translate};

/// What the publisher reads, built by the server.
pub struct PublisherHandles {
    pub policy: Arc<PolicyStore>,
    pub pools: Arc<PoolRegistry>,
    pub membership: Membership,
    pub backends: Arc<GatewayBackendStore>,
    pub secrets: Arc<SecretStore>,
    /// For each model's context length.
    pub scrape: Arc<MetricsRegistry>,
    pub pick_settings: PickSettings,
}

/// Publishes to `state` until `cancel` fires. `cfg` must have passed
/// `validate`.
pub fn spawn_publisher(
    cfg: GatewayConfig,
    handles: PublisherHandles,
    state: Arc<ServerState>,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(run(cfg, handles, state, cancel))
}

async fn run(
    cfg: GatewayConfig,
    handles: PublisherHandles,
    state: Arc<ServerState>,
    cancel: CancellationToken,
) {
    // Subscribed before the first read, so no change between a read and
    // the wait below is lost.
    let mut policy_changed = handles.policy.subscribe();
    let mut pools_changed = handles.pools.subscribe();
    let mut workers_changed = handles.membership.subscribe();
    let mut backends_changed = handles.backends.subscribe();
    let mut secrets_changed = handles.secrets.subscribe();
    let mut synced = false;
    let mut certificates = BTreeSet::new();
    let mut unusable = BTreeSet::new();
    let mut credentials = BTreeSet::new();
    loop {
        let policy = handles.policy.snapshot();
        let pools = handles.pools.snapshot();
        let backends = handles.backends.snapshot();
        let secrets = handles.secrets.snapshot();
        let lists = secrets.listed() && backends.listed() && listed(&cfg, &policy, &pools);
        if synced || lists {
            let fleet = fleet(&pools, &handles.scrape, &handles.pick_settings);
            let Ok(world) = translate(&cfg, &policy, &fleet, &backends, &secrets) else {
                unreachable!("validate checked the gateway names");
            };
            state.publish(&world);
            // gatewayd holds a listener inactive until its secrets arrive
            // and fails the dispatch to a provider without a backend or a
            // credential, and tells Kinference nothing. Each line is logged
            // once for each change of its set.
            if latch(&mut certificates, missing_certificates(&cfg, &world)) {
                tracing::warn!(
                    secrets = ?certificates,
                    "certificate secrets missing or unusable"
                );
            }
            if latch(&mut unusable, unusable_backends(&world, &backends)) {
                tracing::warn!(backends = ?unusable, "provider backends missing or invalid");
            }
            if latch(&mut credentials, missing_backend_secrets(&world)) {
                tracing::warn!(
                    secrets = ?credentials,
                    outside_secret_namespaces = ?outside(&cfg, &credentials),
                    "provider secrets missing or unusable"
                );
            }
            if !std::mem::replace(&mut synced, true) {
                tracing::info!(gateways = world.len(), "config stream synced");
            }
        }
        // `handles` holds every sender, so no channel closes here.
        tokio::select! {
            () = cancel.cancelled() => return,
            _ = policy_changed.changed() => {}
            _ = pools_changed.changed() => {}
            _ = workers_changed.changed() => {}
            _ = backends_changed.changed() => {}
            _ = secrets_changed.changed() => {}
        }
    }
}

/// Whether a first sync from `policy` and `pools` would be whole: the
/// policy snapshot is listed, every worker set of a configured pool has its
/// pool, and discovery has listed that pool's workers.
fn listed(cfg: &GatewayConfig, policy: &PolicyIndex, pools: &PoolMap) -> bool {
    policy.listed()
        && configured_pools(cfg, policy).all(|pool| {
            // Usually a worker set whose pool the reconcile has not built yet.
            let pending = pool
                .unresolved
                .iter()
                .any(|u| u.reason == UnresolvedReason::NoMatchingPool);
            !pending
                && pool.local_destinations().all(|ws| {
                    pools
                        .get(ws.pool_id)
                        .is_some_and(|p| p.registry.is_listed())
                })
        })
}

/// Each `{namespace}/{name}` certificate ref of `cfg` that `world` holds no
/// secret for.
fn missing_certificates(
    cfg: &GatewayConfig,
    world: &HashMap<GatewayId, Snapshot>,
) -> BTreeSet<String> {
    let mut missing = BTreeSet::new();
    for gw in &cfg.gateways {
        let snapshot = parse_gateway_id(&gw.name)
            .ok()
            .and_then(|id| world.get(&id));
        let refs = gw
            .listeners
            .iter()
            .filter_map(|l| l.tls.as_ref())
            .flat_map(|tls| &tls.certificate_refs);
        for r in refs {
            let sent = split_namespaced(r).is_some_and(|(ns, name)| {
                snapshot.is_some_and(|s| s.secrets.contains_key(&SecretKey::new(ns, name)))
            });
            if !sent {
                missing.insert(r.clone());
            }
        }
    }
    missing
}

/// Stores `now` in `latched`. True when `now` is a new set with an entry.
fn latch(latched: &mut BTreeSet<String>, now: BTreeSet<String>) -> bool {
    let log = now != *latched && !now.is_empty();
    *latched = now;
    log
}

/// Each backend reference of `world` without a backend, as
/// `{namespace}/{name}: {reason}`. Only a provider's reference can lack its
/// backend.
fn unusable_backends(
    world: &HashMap<GatewayId, Snapshot>,
    backends: &GatewayBackendIndex,
) -> BTreeSet<String> {
    let mut unusable = BTreeSet::new();
    for snapshot in world.values() {
        let refs = snapshot.routes.values().flat_map(|r| &r.backend_refs);
        for r in refs.filter(|r| !snapshot.backends.contains_key(&BackendKey::new(&r.name))) {
            let Some((ns, name)) = split_namespaced(&r.name) else {
                continue;
            };
            let reason = match backends.get(ns, name) {
                None => "not found".to_string(),
                Some(object) => match backend::validate(&object.spec) {
                    Err(invalid) => invalid.to_string(),
                    Ok(_) => continue,
                },
            };
            unusable.insert(format!("{}: {reason}", r.name));
        }
    }
    unusable
}

/// Each secret that a dialable backend of `world` names and `world` does
/// not hold: a credential as `{namespace}/{name}#{key}`, a CA as
/// `{namespace}/{name}`.
fn missing_backend_secrets(world: &HashMap<GatewayId, Snapshot>) -> BTreeSet<String> {
    let mut missing = BTreeSet::new();
    for snapshot in world.values() {
        let sent = |secret: &pb::SecretKey| {
            snapshot
                .secrets
                .get(&SecretKey::new(&secret.namespace, &secret.name))
        };
        for backend in snapshot.backends.values() {
            let Some(pb::backend_upsert::Kind::Dialable(d)) = &backend.kind else {
                continue;
            };
            if let Some((secret, data_key)) = credential(d)
                && !sent(secret).is_some_and(|s| {
                    s.r#type == pb::SecretType::Opaque as i32 && s.data.contains_key(data_key)
                })
            {
                missing.insert(format!("{}/{}#{data_key}", secret.namespace, secret.name));
            }
            if let Some(ca) = d.tls.as_ref().and_then(|tls| tls.ca.as_ref())
                && !sent(ca).is_some_and(|s| s.r#type == pb::SecretType::Tls as i32)
            {
                missing.insert(format!("{}/{}", ca.namespace, ca.name));
            }
        }
    }
    missing
}

/// The namespaces of `secrets` that `gateway.secret_namespaces` does not
/// list. Kinference watches no Secret there.
fn outside<'a>(cfg: &GatewayConfig, secrets: &'a BTreeSet<String>) -> BTreeSet<&'a str> {
    secrets
        .iter()
        .filter_map(|s| s.split_once('/'))
        .map(|(ns, _)| ns)
        .filter(|ns| !cfg.secret_namespaces.iter().any(|listed| listed == ns))
        .collect()
}

/// The pools of the configured listeners that `policy` holds.
fn configured_pools<'a>(
    cfg: &'a GatewayConfig,
    policy: &'a PolicyIndex,
) -> impl Iterator<Item = &'a ResolvedPool> {
    cfg.gateways
        .iter()
        .flat_map(|gw| &gw.listeners)
        .filter_map(|l| split_namespaced(&l.pool))
        .filter_map(|(ns, name)| policy.lookup(ns, name))
        .map(|pool| &**pool)
}

/// Every worker set's tuning and registered workers. A model's context
/// length comes from the worker's last `/v1/models` scrape.
fn fleet(pools: &PoolMap, scrape: &MetricsRegistry, pick_settings: &PickSettings) -> Fleet {
    let worker_sets = pools
        .iter()
        .map(|pool| {
            let workers = pool
                .registry
                .iter_snapshot()
                .into_iter()
                .map(|(id, w)| {
                    let scraped = scrape.models(id).models;
                    let models = w
                        .current_models
                        .iter()
                        .map(|name| {
                            let len = scraped
                                .iter()
                                .find(|m| &m.name == name)
                                .and_then(|m| m.max_model_len);
                            (name.clone(), len)
                        })
                        .collect();
                    Worker {
                        id,
                        block_size: w.block_size(),
                        name: w.worker_id_str,
                        score_addr: w.score_addr,
                        http_url: w.http_url,
                        models,
                        synced: w.initial_sync_complete,
                    }
                })
                .collect();
            let set = WorkerSet {
                key: pool.key.clone(),
                name: pool.name.clone(),
                profile: pool.profile.clone(),
                predictor: pool.predictor.clone(),
                picker: pool.picker.clone(),
                tokenize_mode: pool.tokenize_mode,
                render_base_url: pool.render_base_url.clone(),
                workers,
            };
            (pool.id, set)
        })
        .collect();
    Fleet {
        worker_sets,
        pick_settings: Some(pick_settings.clone()),
    }
}

#[cfg(test)]
mod tests;

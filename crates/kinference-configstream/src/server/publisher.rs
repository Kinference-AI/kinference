//! The publisher: builds the snapshot again on each change of the policy
//! snapshot, of the set of worker sets, of a worker or of a watched Secret,
//! and publishes it.
//!
//! The first publish waits until the policy snapshot and the Secrets are
//! listed and discovery has listed the workers of the accepted pool.
//! After that, every change publishes at once.

use std::collections::BTreeSet;
use std::sync::Arc;

use gateway_cp_proto::v1 as pb;
use gateway_state::SecretKey;
use kinference_fleet_state::pool::{PoolMap, PoolRegistry};
use kinference_fleet_state::samples::MetricsRegistry;
use kinference_fleet_state::workers::Membership;
use kinference_policy::resolve::{PolicyIndex, UnresolvedReason};
use kinference_policy::secrets::SecretStore;
use kinference_policy::store::PolicyStore;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::ServerState;
use crate::config::{DataPlaneConfig, GatewayConfig};
use crate::snapshot::Snapshot;
use crate::translate::dialable::credential;
use crate::translate::{Fleet, PickSettings, Worker, WorkerSet, translate};

/// What the publisher reads, built by the server.
pub struct PublisherHandles {
    pub policy: Arc<PolicyStore>,
    pub pools: Arc<PoolRegistry>,
    pub membership: Membership,
    pub secrets: Arc<SecretStore>,
    /// For each model's context length.
    pub scrape: Arc<MetricsRegistry>,
    pub pick_settings: PickSettings,
}

/// Publishes to `state` until `cancel` fires. `gateway` must have passed
/// `validate`.
pub fn spawn_publisher(
    gateway: GatewayConfig,
    data_plane: DataPlaneConfig,
    handles: PublisherHandles,
    state: Arc<ServerState>,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(run(gateway, data_plane, handles, state, cancel))
}

async fn run(
    gateway: GatewayConfig,
    data_plane: DataPlaneConfig,
    handles: PublisherHandles,
    state: Arc<ServerState>,
    cancel: CancellationToken,
) {
    // Subscribed before the first read, so no change between a read and
    // the wait below is lost.
    let mut policy_changed = handles.policy.subscribe();
    let mut pools_changed = handles.pools.subscribe();
    let mut workers_changed = handles.membership.subscribe();
    let mut secrets_changed = handles.secrets.subscribe();
    let mut synced = false;
    let mut credentials = BTreeSet::new();
    loop {
        let policy = handles.policy.snapshot();
        let pools = handles.pools.snapshot();
        let secrets = handles.secrets.snapshot();
        let lists = secrets.listed() && listed(&policy, &pools);
        if synced || lists {
            let fleet = fleet(&pools, &handles.scrape, &handles.pick_settings);
            let world = translate(&data_plane, &policy, &fleet, &secrets);
            state.publish(&world);
            // gatewayd fails the dispatch to a provider without a credential,
            // and tells Kinference nothing. The line is logged once for each
            // change of its set.
            if latch(&mut credentials, missing_backend_secrets(&world)) {
                tracing::warn!(
                    secrets = ?credentials,
                    outside_secret_namespaces = ?outside(&gateway, &credentials),
                    "provider secrets missing or unusable"
                );
            }
            if !std::mem::replace(&mut synced, true) {
                tracing::info!("config stream synced");
            }
        }
        // `handles` holds every sender, so no channel closes here.
        tokio::select! {
            () = cancel.cancelled() => return,
            _ = policy_changed.changed() => {}
            _ = pools_changed.changed() => {}
            _ = workers_changed.changed() => {}
            _ = secrets_changed.changed() => {}
        }
    }
}

/// Whether a first sync from `policy` and `pools` would be whole: the
/// policy snapshot is listed, every worker set of the accepted pool has its
/// pool, and discovery has listed that pool's workers.
fn listed(policy: &PolicyIndex, pools: &PoolMap) -> bool {
    policy.listed()
        && policy.accepted().is_none_or(|pool| {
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

/// Stores `now` in `latched`. True when `now` is a new set with an entry.
fn latch(latched: &mut BTreeSet<String>, now: BTreeSet<String>) -> bool {
    let log = now != *latched && !now.is_empty();
    *latched = now;
    log
}

/// Each secret that a dialable backend of `snapshot` names and `snapshot`
/// does not hold: a credential as `{namespace}/{name}#{key}`, a CA as
/// `{namespace}/{name}`.
fn missing_backend_secrets(snapshot: &Snapshot) -> BTreeSet<String> {
    let mut missing = BTreeSet::new();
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

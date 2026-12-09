//! The publisher: builds every gateway's snapshot again on each change of
//! the policy snapshot, of the set of worker sets, of a worker registry or
//! of a watched Secret, and publishes it.
//!
//! The first publish waits until the policy snapshot and the Secrets are
//! listed and discovery has listed the workers of every configured pool.
//! After that, every change publishes at once.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use gateway_state::SecretKey;
use kinference_fleet::pool::{PoolMap, PoolRegistry};
use kinference_fleet::workers::Membership;
use kinference_policy::gateway_backends::GatewayBackendIndex;
use kinference_policy::resolve::{PolicyIndex, ResolvedPool, UnresolvedReason};
use kinference_policy::secrets::SecretStore;
use kinference_policy::store::PolicyStore;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::ServerState;
use crate::config::GatewayConfig;
use crate::snapshot::{GatewayId, Snapshot, parse_gateway_id, split_namespaced};
use crate::translate::{Worker, Workers, translate};

/// What the publisher reads, built by the server.
pub struct PublisherHandles {
    pub policy: Arc<PolicyStore>,
    pub pools: Arc<PoolRegistry>,
    pub membership: Membership,
    pub secrets: Arc<SecretStore>,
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
    let mut secrets_changed = handles.secrets.subscribe();
    let mut synced = false;
    let mut missing = BTreeSet::new();
    loop {
        let policy = handles.policy.snapshot();
        let pools = handles.pools.snapshot();
        let secrets = handles.secrets.snapshot();
        if synced || (secrets.listed() && listed(&cfg, &policy, &pools)) {
            let Ok(world) = translate(
                &cfg,
                &policy,
                &workers(&pools),
                &GatewayBackendIndex::listed_empty(),
                &secrets,
            ) else {
                unreachable!("validate checked the gateway names");
            };
            state.publish(&world);
            // gatewayd holds a listener inactive until its secrets arrive,
            // and tells Kinference nothing. Logged once for each change of
            // the set.
            let now_missing = missing_certificates(&cfg, &world);
            if now_missing != missing {
                if !now_missing.is_empty() {
                    tracing::warn!(
                        secrets = ?now_missing,
                        "certificate secrets missing or unusable"
                    );
                }
                missing = now_missing;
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

/// The registered workers of every worker set. A worker whose address is
/// not `ip:port` is left out, because gatewayd rejects an update that holds
/// such an endpoint.
fn workers(pools: &PoolMap) -> Workers {
    pools
        .iter()
        .map(|pool| {
            let workers = pool
                .registry
                .iter_snapshot()
                .into_iter()
                .filter_map(|(_, w)| {
                    Some(Worker {
                        name: w.worker_id_str,
                        addr: w.score_addr.parse().ok()?,
                    })
                })
                .collect();
            (pool.id, workers)
        })
        .collect()
}

#[cfg(test)]
mod tests;

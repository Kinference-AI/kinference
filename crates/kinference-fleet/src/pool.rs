//! The pool lifecycle: [`PoolManager`] creates, updates, retires and reaps
//! pools, and [`PoolHooks`] starts and stops what feeds a pool.

use std::collections::BTreeMap;
use std::error::Error as StdError;
use std::sync::Arc;
use std::time::{Duration, Instant};

use kinference_fleet_state::blocks::{BlockFeed, BlockSinks};
use kinference_fleet_state::inflight::InflightPrefixes;
use kinference_fleet_state::models::ModelIndex;
use kinference_fleet_state::pool::{Pool, PoolMap, PoolRegistry, PoolSpec};
use kinference_fleet_state::workers::{Membership, WorkerRegistry};
use kinference_policy::{PoolId, PoolKey};
use tokio_util::sync::CancellationToken;

use crate::discovery::{DiscoveryConfig, WorkerConfig};
use crate::error::Error;
use crate::eviction::EvictionTx;
use crate::metrics::FleetMetrics;

/// What a reconcile takes for one worker set. A reconcile compares two
/// with `PartialEq` to decide on an update or a resurrection.
#[derive(Debug, Clone, PartialEq)]
pub struct WorkerSetSpec {
    pub pool: PoolSpec,
    pub discovery: DiscoveryConfig,
}

/// What one worker's tasks (the ingest listener, the metrics poller, the
/// warm-up) need from the worker, its pool and the coordinator. Built once
/// per worker by the coordinator and cloned into each task.
///
/// Holds the pool's handles rather than the `Pool` itself: the reaper takes a
/// retired pool as idle once nothing else holds it, and a per-worker task
/// may outlive retirement by a few seconds.
#[derive(Clone)]
pub struct WorkerContext {
    pub cfg: WorkerConfig,
    /// The worker's `score_addr`, the key the pick path and the ingest
    /// listener share for inflight prefixes.
    pub endpoint_key: String,
    pub pool_id: PoolId,
    pub pool_name: String,
    pub registry: Arc<WorkerRegistry>,
    /// Bump it after a change to the worker's entry that the config stream
    /// sends.
    pub membership: Membership,
    pub blocks: Arc<BlockFeed>,
    pub inflight_prefixes: Arc<InflightPrefixes>,
    pub prom: Arc<FleetMetrics>,
    pub models: Arc<ModelIndex>,
    pub eviction_tx: EvictionTx,
    /// The per-worker token; cancelled when the worker is removed or evicted.
    pub cancel: CancellationToken,
}

/// Side effects that belong to subsystems the manager doesn't depend on
/// (discovery, the coordinator channel). Implemented by
/// `fleet::coordinator::Coordinator`.
pub trait PoolHooks: Send + Sync {
    /// Start everything that feeds a new pool: its discovery task and the
    /// forwarder that tags its `WorkerChange`s onto the shared coordinator
    /// channel.
    ///
    /// On `Err` the pool is not published.
    fn on_create(&self, pool: &Arc<Pool>, spec: &WorkerSetSpec) -> Result<(), Error>;

    /// Drop every fleet-wide trace of this pool's workers: metrics samples,
    /// per-worker tasks.
    ///
    /// MUST NOT call into the pool's `KvIndexer`: its subtree goes away with
    /// the whole tree at reap, and calling `remove_worker` here would race the
    /// cancellation the reaper is about to do. MUST NOT cancel the pool token.
    fn on_retire(&self, pool: &Arc<Pool>);
}

/// When a retired pool may be reaped.
#[derive(Debug, Clone, Copy)]
pub struct ReapPolicy {
    /// Grace period after retirement before reaping is even considered, so a
    /// worker set that flaps can be resurrected with its cache intact.
    pub linger: Duration,
    /// Hard backstop: past this the pool is reaped regardless, with a warning,
    /// so a leaked `Arc<Pool>` can't pin an OS thread forever.
    pub backstop: Duration,
}

impl Default for ReapPolicy {
    fn default() -> Self {
        Self {
            linger: Duration::from_secs(30),
            backstop: Duration::from_secs(600),
        }
    }
}

enum CreateOutcome {
    Created,
    /// A retired pool with an identical spec came back: same `PoolId`, same
    /// radix tree, no re-warm.
    Resurrected,
    /// `on_create` refused; nothing was published.
    Failed,
}

struct Retired {
    pool: Arc<Pool>,
    spec: WorkerSetSpec,
    at: Instant,
}

/// What one reconcile did. Returned for logging and for tests; the manager
/// itself does not act on it.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ReconcileReport {
    pub created: Vec<PoolKey>,
    pub resurrected: Vec<PoolKey>,
    /// Tuning changed; same pool, same cache, new coefficients.
    pub updated: Vec<PoolKey>,
    pub retired: Vec<PoolKey>,
    /// `on_create` failed; nothing was published.
    pub failed: Vec<PoolKey>,
}

impl ReconcileReport {
    pub fn is_noop(&self) -> bool {
        self == &Self::default()
    }
}

/// Pool lifecycle: create, update, retire, reap.
///
/// `PoolManager` is owned by a single reconcile task and takes `&mut self`, so
/// the live map needs no lock. The rest of the process reads the
/// [`PoolRegistry`] snapshot it publishes.
///
/// Teardown is two-phase, because the vendored `KvIndexer::apply_event` and
/// `remove_worker` `.unwrap()` a channel send and panic once the indexer's
/// token is cancelled:
///
/// 1. Retire, synchronously: publish a snapshot without the pool, drop its
///    model claims, stop its discovery, evict its workers without
///    touching the indexer, and move it to `retired`. The token stays live.
/// 2. Reap, on a sweep: once nothing else holds the pool and a linger has
///    passed, cancel the token (the indexer thread exits) and drop it.
///
/// Nothing outlives `pick_and_record` holding an `Arc<Pool>` (a pending
/// observation holds the registries directly), so `strong_count == 1` means
/// no request is inside the pool.
///
/// A watch reconnect or `delete --all && apply` retires and recreates a worker
/// set within seconds, so create first looks in `retired` for the same
/// [`PoolKey`] with an identical spec and resurrects it in place, keeping its
/// `PoolId`, radix tree and registry.
pub struct PoolManager {
    registry: Arc<PoolRegistry>,
    /// The live set, ordered so replicas publish pools in the same order.
    live: BTreeMap<PoolKey, (Arc<Pool>, WorkerSetSpec)>,
    retired: Vec<Retired>,
    hooks: Arc<dyn PoolHooks>,
    /// Process-wide token; every pool takes a child of it.
    parent: tokio_util::sync::CancellationToken,
    models: Arc<ModelIndex>,
    sinks: BlockSinks,
    reap: ReapPolicy,
}

impl PoolManager {
    pub fn new(
        registry: Arc<PoolRegistry>,
        hooks: Arc<dyn PoolHooks>,
        parent: tokio_util::sync::CancellationToken,
        models: Arc<ModelIndex>,
        sinks: BlockSinks,
        reap: ReapPolicy,
    ) -> Self {
        Self {
            registry,
            live: BTreeMap::new(),
            retired: Vec::new(),
            hooks,
            parent,
            models,
            sinks,
            reap,
        }
    }

    /// Bring the live set in line with `desired`.
    ///
    /// An empty `desired` retires everything, so the caller must not reconcile
    /// before its watch has listed.
    pub fn reconcile(&mut self, desired: Vec<WorkerSetSpec>) -> ReconcileReport {
        let mut report = ReconcileReport::default();
        let wanted: BTreeMap<PoolKey, WorkerSetSpec> = desired
            .into_iter()
            .map(|s| (s.pool.key.clone(), s))
            .collect();

        let going: Vec<PoolKey> = self
            .live
            .keys()
            .filter(|k| !wanted.contains_key(*k))
            .cloned()
            .collect();
        for key in going {
            self.retire(&key);
            report.retired.push(key);
        }

        for (key, spec) in wanted {
            match self.live.get(&key) {
                Some((_, live_spec)) if *live_spec == spec => {}
                Some((pool, live_spec)) => {
                    // A declared model list is per-worker state in the shared
                    // registry, so push a change into the existing workers.
                    if live_spec.pool.static_models != spec.pool.static_models {
                        let touched = pool
                            .registry
                            .reset_declared_models(spec.pool.static_models.as_deref());
                        self.models.release(pool.id, &pool.name);
                        if let Some(models) = spec.pool.static_models.as_deref() {
                            self.models.associate(pool.id, &pool.name, models);
                        }
                        tracing::info!(
                            workerset = %key,
                            workers = touched,
                            models = ?spec.pool.static_models,
                            "declared models changed"
                        );
                    }
                    // Copy-on-write: new values, same id, same warm cache.
                    let next = Arc::new(pool.with_spec(&spec.pool));
                    tracing::info!(
                        workerset = %key,
                        profile = %spec.pool.profile,
                        "worker set updated"
                    );
                    self.live.insert(key.clone(), (next, spec));
                    self.publish();
                    report.updated.push(key);
                }
                None => match self.create(spec) {
                    CreateOutcome::Created => report.created.push(key),
                    CreateOutcome::Resurrected => report.resurrected.push(key),
                    CreateOutcome::Failed => report.failed.push(key),
                },
            }
        }
        report
    }

    /// Reap retired pools that nothing is using any more.
    ///
    /// Returns how many were reaped. Only touches the retired list, normally
    /// empty.
    pub fn sweep(&mut self) -> usize {
        let (linger, backstop) = (self.reap.linger, self.reap.backstop);
        let mut reaped = 0;
        self.retired.retain(|r| {
            let age = r.at.elapsed();
            // `strong_count == 1` means this list holds the only reference:
            // no pick is inside the pool and no snapshot still lists it.
            let idle = Arc::strong_count(&r.pool) == 1;
            if age < linger || (!idle && age < backstop) {
                return true;
            }
            if !idle {
                tracing::warn!(
                    workerset = %r.pool.key,
                    strong_count = Arc::strong_count(&r.pool),
                    age_secs = age.as_secs(),
                    "reaping a retired worker set that still has handles"
                );
            }
            // Cancelled here, not at retire; see `Pool::cancel`.
            r.pool.cancel.cancel();
            tracing::debug!(workerset = %r.pool.key, age_secs = age.as_secs(), "worker set reaped");
            reaped += 1;
            false
        });
        reaped
    }

    /// Live pools, for logging and tests.
    pub fn live_keys(&self) -> Vec<PoolKey> {
        self.live.keys().cloned().collect()
    }

    #[cfg(test)]
    fn retired_keys(&self) -> Vec<PoolKey> {
        self.retired.iter().map(|r| r.pool.key.clone()).collect()
    }

    #[cfg(test)]
    fn live_pool(&self, key: &PoolKey) -> Option<&Arc<Pool>> {
        self.live.get(key).map(|(p, _)| p)
    }

    /// Bring a worker set into service, reusing a retired pool when one matches
    /// exactly.
    fn create(&mut self, spec: WorkerSetSpec) -> CreateOutcome {
        let (pool, resurrected) = match self.take_resurrectable(&spec) {
            Some(pool) => (pool, true),
            None => (
                Arc::new(Pool::from_spec_with_sinks(
                    PoolId::next(),
                    &spec.pool,
                    &self.parent,
                    self.sinks.clone(),
                )),
                false,
            ),
        };
        // Hooks before publishing, so a published pool is fully wired.
        if let Err(err) = self.hooks.on_create(&pool, &spec) {
            tracing::error!(
                workerset = %spec.pool.key,
                error = &err as &dyn StdError,
                "failed to start the worker set's discovery"
            );
            if resurrected {
                // Put it back so it still gets reaped.
                self.retired.push(Retired {
                    pool,
                    spec,
                    at: Instant::now(),
                });
            }
            return CreateOutcome::Failed;
        }
        tracing::info!(
            workerset = %spec.pool.key,
            profile = %spec.pool.profile,
            resurrected,
            "worker set created"
        );
        self.live.insert(spec.pool.key.clone(), (pool, spec));
        self.publish();
        if resurrected {
            CreateOutcome::Resurrected
        } else {
            CreateOutcome::Created
        }
    }

    /// Pull a retired pool back if its spec is unchanged.
    ///
    /// A changed spec doesn't resurrect: the retired pool's indexer and
    /// registry belong to the old one.
    fn take_resurrectable(&mut self, spec: &WorkerSetSpec) -> Option<Arc<Pool>> {
        let idx = self
            .retired
            .iter()
            .position(|r| r.pool.key == spec.pool.key && r.spec == *spec)?;
        Some(self.retired.remove(idx).pool)
    }

    fn retire(&mut self, key: &PoolKey) {
        let Some((pool, spec)) = self.live.remove(key) else {
            return;
        };
        // 1. Stop routing to it, so no new pick enters during teardown.
        self.publish();
        // 2. Drop its model claims.
        self.models.release(pool.id, &pool.name);
        // 3. Fleet-wide worker state (metrics, per-worker tasks), without
        //    touching the indexer; see `PoolHooks::on_retire`.
        self.hooks.on_retire(&pool);
        tracing::info!(
            workerset = %key,
            strong_count = Arc::strong_count(&pool),
            "worker set retired"
        );
        self.retired.push(Retired {
            pool,
            spec,
            at: Instant::now(),
        });
    }

    fn publish(&self) {
        let pools: Vec<Arc<Pool>> = self.live.values().map(|(p, _)| p.clone()).collect();
        self.registry.publish(Arc::new(PoolMap::from_pools(pools)));
    }
}

/// A minimal worker set for the fleet's tests.
#[cfg(test)]
pub(crate) fn test_worker_set(name: &str) -> WorkerSetSpec {
    WorkerSetSpec {
        pool: kinference_fleet_state::pool::test_spec(name),
        discovery: DiscoveryConfig::default(),
    }
}

#[cfg(test)]
mod tests;

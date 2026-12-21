//! The fleet state that the control plane sends: inference pools, worker
//! sets and workers.
//!
//! [`Fleet`] sits inside the store, so each change takes the store's lock.
//! A reader takes a [`FleetView`] once and never takes that lock: each
//! handle in the view has its own.
//!
//! A worker set owns one `Pool`. The store drops a pool and never cancels
//! its token, because the pool's index panics when a writer reaches it
//! after the cancel.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use gateway_config::backend::{BackendAuth, BackendTls};
use kinference_fleet_state::FleetHandles;
use kinference_fleet_state::blocks::BlockSinks;
use kinference_fleet_state::models::ModelIndex;
use kinference_fleet_state::pool::{Pool, PoolMap, PoolRegistry, PoolSpec};
use kinference_fleet_state::samples::{MetricsRegistry, ModelEntry, ModelsInfo};
use kinference_fleet_state::workers::{Membership, WorkerEntry};
use kinference_policy::compile::CompiledPolicy;
use kinference_policy::crd::{InferencePolicySpec, ModelAlias};
use kinference_policy::resolve::{
    Acceptance, PolicyIndex, ResolvedDestination, ResolvedPool, ResolvedProvider, ResolvedWorkerSet,
};
use kinference_policy::store::PolicyStore;
use kinference_policy::{PoolId, PoolKey};
use tokio_util::sync::CancellationToken;

use crate::key::InferencePoolKey;

/// What a reader clones once and then reads without the store's lock.
#[derive(Clone)]
pub struct FleetView {
    /// The worker sets' pools, the model index and the load samples.
    pub handles: FleetHandles,
    /// Rebuilt from the inference pools on each change of a pool or of a
    /// worker set.
    pub policy: Arc<PolicyStore>,
}

/// An inference pool as the control plane sends it. A destination names
/// its worker set by key, and the store resolves the key.
#[derive(Debug, Clone)]
pub struct InferencePool {
    pub key: InferencePoolKey,
    pub resource_version: String,
    pub policy: Arc<CompiledPolicy>,
    pub policy_source: Option<Arc<InferencePolicySpec>>,
    pub destinations: Vec<Destination>,
}

// A pool holds a handful of destinations, so the size of the provider
// variant costs little.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone)]
pub enum Destination {
    WorkerSet(PoolKey),
    Provider {
        provider: ResolvedProvider,
        dial: ProviderDial,
    },
}

/// How gatewayd reaches a provider, before the store resolves the Secrets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderDial {
    /// A hostname or a literal IP.
    pub host: String,
    pub port: u16,
    /// Goes ahead of the request path.
    pub path_prefix: Option<String>,
    /// `None` dials in the clear.
    pub tls: Option<BackendTls>,
    /// `None` sends no credential.
    pub auth: Option<BackendAuth>,
}

#[derive(Debug, Clone)]
pub struct WorkerSet {
    pub spec: PoolSpec,
    pub labels: BTreeMap<String, String>,
    pub aliases: Vec<ModelAlias>,
    pub service_name: String,
    pub kv_events_declared: bool,
}

impl WorkerSet {
    fn same(&self, other: &Self) -> bool {
        self.spec == other.spec
            && self.labels == other.labels
            && self.service_name == other.service_name
            && self.kv_events_declared == other.kv_events_declared
            && self.aliases.len() == other.aliases.len()
            && self
                .aliases
                .iter()
                .zip(&other.aliases)
                .all(|(a, b)| a.name == b.name && a.aliases == b.aliases)
    }
}

#[derive(Debug, Clone)]
pub struct Worker {
    pub id: u64,
    pub worker_set: PoolKey,
    pub entry: WorkerEntry,
    /// The worker's models with their context lengths.
    pub models: Vec<ModelEntry>,
}

struct HeldWorkerSet {
    pool: Arc<Pool>,
    set: WorkerSet,
}

pub(crate) struct Fleet {
    view: FleetView,
    /// The parent of each pool's token. Never cancelled.
    root: CancellationToken,
    worker_sets: BTreeMap<PoolKey, HeldWorkerSet>,
    /// Every worker that the control plane sent. A worker whose worker set
    /// is missing is in no registry, and joins one when the set arrives.
    workers: HashMap<u64, Worker>,
    inference_pools: HashMap<InferencePoolKey, InferencePool>,
}

impl Default for Fleet {
    fn default() -> Self {
        let policy = PolicyStore::new();
        policy.publish(Arc::new(PolicyIndex::listed_empty()));
        Self {
            view: FleetView {
                handles: FleetHandles {
                    pools: PoolRegistry::new(),
                    models: Arc::new(ModelIndex::new()),
                    scrape: Arc::new(MetricsRegistry::new()),
                    membership: Membership::default(),
                    block_sinks: BlockSinks::default(),
                },
                policy,
            },
            root: CancellationToken::new(),
            worker_sets: BTreeMap::new(),
            workers: HashMap::new(),
            inference_pools: HashMap::new(),
        }
    }
}

impl Fleet {
    pub(crate) fn view(&self) -> &FleetView {
        &self.view
    }

    pub(crate) fn inference_pool_keys(&self) -> impl Iterator<Item = InferencePoolKey> + '_ {
        self.inference_pools.keys().cloned()
    }

    pub(crate) fn worker_set_keys(&self) -> impl Iterator<Item = PoolKey> + '_ {
        self.worker_sets.keys().cloned()
    }

    pub(crate) fn worker_ids(&self) -> impl Iterator<Item = u64> + '_ {
        self.workers.keys().copied()
    }

    pub(crate) fn upsert_worker_set(&mut self, set: WorkerSet) {
        let key = set.spec.key.clone();
        let (pool, new) = match self.worker_sets.get(&key) {
            Some(held) if held.set.same(&set) => return,
            Some(held) => (Arc::new(held.pool.with_spec(&set.spec)), false),
            None => {
                let pool = Pool::from_spec(PoolId::next(), &set.spec, &self.root);
                // The control plane sends a worker set after its first list.
                pool.registry.mark_listed();
                (Arc::new(pool), true)
            }
        };
        self.worker_sets
            .insert(key.clone(), HeldWorkerSet { pool, set });
        if new {
            for worker in self.workers.values().filter(|w| w.worker_set == key) {
                self.place(worker);
            }
        }
        self.publish_pools();
        self.publish_policy();
    }

    pub(crate) fn remove_worker_set(&mut self, key: &PoolKey) {
        let Some(held) = self.worker_sets.remove(key) else {
            return;
        };
        let handles = &self.view.handles;
        handles.models.release(held.pool.id, &held.pool.name);
        for worker in self.workers.values().filter(|w| &w.worker_set == key) {
            handles.scrape.forget(worker.id);
        }
        handles.membership.bump();
        self.publish_pools();
        self.publish_policy();
    }

    pub(crate) fn upsert_worker(&mut self, worker: Worker) {
        if let Some(prev) = self.workers.get(&worker.id)
            && prev.worker_set != worker.worker_set
        {
            self.unplace(prev);
        }
        self.place(&worker);
        self.workers.insert(worker.id, worker);
    }

    pub(crate) fn remove_worker(&mut self, id: u64) {
        if let Some(worker) = self.workers.remove(&id) {
            self.unplace(&worker);
        }
    }

    pub(crate) fn inference_pools(&self) -> impl Iterator<Item = &InferencePool> + '_ {
        self.inference_pools.values()
    }

    pub(crate) fn inference_pool(&self, key: &InferencePoolKey) -> Option<&InferencePool> {
        self.inference_pools.get(key)
    }

    pub(crate) fn upsert_inference_pool(&mut self, pool: InferencePool) {
        self.inference_pools.insert(pool.key.clone(), pool);
        self.publish_policy();
    }

    pub(crate) fn remove_inference_pool(&mut self, key: &InferencePoolKey) {
        if self.inference_pools.remove(key).is_some() {
            self.publish_policy();
        }
    }

    /// Registers the worker in its worker set's pool. Does nothing while
    /// the worker set is missing.
    fn place(&self, worker: &Worker) {
        let Some(held) = self.worker_sets.get(&worker.worker_set) else {
            return;
        };
        let handles = &self.view.handles;
        held.pool.registry.replace(worker.id, worker.entry.clone());
        handles.scrape.record_models(
            worker.id,
            ModelsInfo {
                models: worker.models.clone(),
            },
        );
        handles
            .models
            .associate(held.pool.id, &held.pool.name, &worker.entry.current_models);
        handles.membership.bump();
    }

    fn unplace(&self, worker: &Worker) {
        let handles = &self.view.handles;
        if let Some(held) = self.worker_sets.get(&worker.worker_set) {
            held.pool.registry.unregister(worker.id);
        }
        handles.scrape.forget(worker.id);
        handles.membership.bump();
    }

    fn publish_pools(&self) {
        let pools = self.worker_sets.values().map(|h| h.pool.clone()).collect();
        self.view
            .handles
            .pools
            .publish(Arc::new(PoolMap::from_pools(pools)));
    }

    fn publish_policy(&self) {
        let pools = self
            .inference_pools
            .values()
            .map(|pool| Arc::new(self.resolve(pool)));
        self.view
            .policy
            .publish(Arc::new(PolicyIndex::from_pools(pools)));
    }

    /// The pool with each worker set key resolved. A destination whose
    /// worker set is missing is left out, and comes back with the set.
    fn resolve(&self, pool: &InferencePool) -> ResolvedPool {
        let destinations = pool
            .destinations
            .iter()
            .filter_map(|dest| match dest {
                Destination::Provider { provider, .. } => {
                    Some(ResolvedDestination::Provider(provider.clone()))
                }
                Destination::WorkerSet(key) => {
                    let held = self.worker_sets.get(key)?;
                    Some(ResolvedDestination::Local(ResolvedWorkerSet {
                        name: key.name.clone(),
                        namespace: key.namespace.clone().unwrap_or_default(),
                        labels: held.set.labels.clone(),
                        pool_id: held.pool.id,
                        service_name: held.set.service_name.clone(),
                        kv_events_declared: held.set.kv_events_declared,
                        aliases: held.set.aliases.clone(),
                    }))
                }
            })
            .collect();
        ResolvedPool {
            namespace: pool.key.namespace.clone(),
            name: pool.key.name.clone(),
            // Kinference sends only the pool that it accepted.
            acceptance: Acceptance::Accepted,
            uid: None,
            resource_version: pool.resource_version.clone(),
            generation: None,
            policy: pool.policy.clone(),
            policy_source: pool.policy_source.clone(),
            dangling_policy: None,
            destinations,
            unresolved: Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests;

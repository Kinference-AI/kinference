//! The `GatewayBackend` objects that the config stream reads, and the store
//! that holds them.

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use kube::ResourceExt;
use tokio::sync::watch;

use crate::crd::GatewayBackend;
use crate::resolve::ObjKey;

/// Every watched `GatewayBackend`, by `(namespace, name)`.
#[derive(Debug, Default)]
pub struct GatewayBackendIndex {
    by_key: HashMap<ObjKey, Arc<GatewayBackend>>,
    /// False until the watch has listed.
    listed: bool,
}

impl GatewayBackendIndex {
    /// Build from a reflector store that has completed its initial list.
    pub fn build(objects: &[Arc<GatewayBackend>]) -> Self {
        let by_key = objects
            .iter()
            .filter_map(|o| Some(((o.namespace()?, o.name_any()), o.clone())))
            .collect();
        Self {
            by_key,
            listed: true,
        }
    }

    /// A listed index without an object.
    pub fn listed_empty() -> Self {
        Self {
            by_key: HashMap::new(),
            listed: true,
        }
    }

    /// Whether the watch has listed. A [`Self::get`] miss is only
    /// meaningful when true.
    pub fn listed(&self) -> bool {
        self.listed
    }

    pub fn get(&self, namespace: &str, name: &str) -> Option<&GatewayBackend> {
        self.by_key
            .get(&(namespace.to_string(), name.to_string()))
            .map(|o| &**o)
    }
}

/// The published index: the controller writes it, the config stream reads
/// it. A poisoned lock is recovered, since a publish is one pointer swap.
pub struct GatewayBackendStore {
    current: RwLock<Arc<GatewayBackendIndex>>,
    /// Bumped on every publish.
    generation: watch::Sender<u64>,
}

impl Default for GatewayBackendStore {
    fn default() -> Self {
        Self {
            current: RwLock::default(),
            generation: watch::channel(0).0,
        }
    }
}

impl GatewayBackendStore {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn snapshot(&self) -> Arc<GatewayBackendIndex> {
        self.current
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Wake up whenever an index is published.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.generation.subscribe()
    }

    pub fn publish(&self, index: Arc<GatewayBackendIndex>) {
        *self.current.write().unwrap_or_else(|p| p.into_inner()) = index;
        // After the write, so a woken reader sees the new index.
        self.generation.send_modify(|g| *g = g.wrapping_add(1));
    }
}

#[cfg(test)]
mod tests;

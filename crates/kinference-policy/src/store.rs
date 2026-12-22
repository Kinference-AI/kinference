//! The policy snapshot: the controller publishes it, the router and the
//! admin API read it.

use std::sync::{Arc, RwLock};

use tokio::sync::watch;

use crate::resolved::PolicyIndex;

/// The published snapshot. Read on the pick hot path: take the read lock,
/// clone the `Arc`, release. A poisoned lock is recovered, since a publish
/// is one pointer swap and cannot leave the value torn.
pub struct PolicyStore {
    current: RwLock<Arc<PolicyIndex>>,
    /// Bumped on every publish.
    generation: watch::Sender<u64>,
}

impl Default for PolicyStore {
    fn default() -> Self {
        Self {
            current: RwLock::default(),
            generation: watch::channel(0).0,
        }
    }
}

impl PolicyStore {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn snapshot(&self) -> Arc<PolicyIndex> {
        self.current
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Wake up whenever a snapshot is published.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.generation.subscribe()
    }

    pub fn publish(&self, index: Arc<PolicyIndex>) {
        *self.current.write().unwrap_or_else(|p| p.into_inner()) = index;
        // After the write, so a woken reader sees the new snapshot.
        self.generation.send_modify(|g| *g = g.wrapping_add(1));
    }
}

#[cfg(test)]
mod tests;

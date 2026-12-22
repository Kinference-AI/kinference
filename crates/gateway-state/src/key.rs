use std::collections::HashSet;
use std::fmt;

use kinference_policy::PoolKey;
pub use kinference_policy::key::{InferencePoolKey, SecretKey};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ProviderKey {
    pub namespace: String,
    pub name: String,
}

impl ProviderKey {
    pub fn new(namespace: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            name: name.into(),
        }
    }
}

impl fmt::Display for ProviderKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.namespace, self.name)
    }
}

/// Keep-set for [`crate::Store::retain`].
#[derive(Debug, Default, Clone)]
pub struct RegisteredKeys {
    pub secrets: HashSet<SecretKey>,
    pub inference_pools: HashSet<InferencePoolKey>,
    /// Worker sets, by the key of their pool.
    pub worker_sets: HashSet<PoolKey>,
    /// Workers, by id.
    pub workers: HashSet<u64>,
}

use std::collections::HashSet;
use std::fmt;

use kinference_policy::PoolKey;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ExtensionKey {
    pub namespace: String,
    pub name: String,
}

impl ExtensionKey {
    pub fn new(namespace: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            name: name.into(),
        }
    }

    /// A key with no namespace — a flat local config.
    pub fn local(name: impl Into<String>) -> Self {
        Self::new("", name)
    }
}

impl fmt::Display for ExtensionKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.namespace.is_empty() {
            f.write_str(&self.name)
        } else {
            write!(f, "{}/{}", self.namespace, self.name)
        }
    }
}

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

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SecretKey {
    /// Kubernetes namespace of the Secret. Empty for secrets from a
    /// flat local config, which has no namespaces.
    pub namespace: String,
    pub name: String,
}

impl SecretKey {
    pub fn new(namespace: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            name: name.into(),
        }
    }

    /// A secret from a flat local config (no namespace).
    pub fn local(name: impl Into<String>) -> Self {
        Self::new("", name)
    }
}

impl fmt::Display for SecretKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.namespace.is_empty() {
            f.write_str(&self.name)
        } else {
            write!(f, "{}/{}", self.namespace, self.name)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct InferencePoolKey {
    pub namespace: String,
    pub name: String,
}

impl InferencePoolKey {
    pub fn new(namespace: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            name: name.into(),
        }
    }
}

impl fmt::Display for InferencePoolKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.namespace, self.name)
    }
}

/// Keep-set for [`crate::Store::retain`].
#[derive(Debug, Default, Clone)]
pub struct RegisteredKeys {
    pub secrets: HashSet<SecretKey>,
    pub extensions: HashSet<ExtensionKey>,
    pub inference_pools: HashSet<InferencePoolKey>,
    /// Worker sets, by the key of their pool.
    pub worker_sets: HashSet<PoolKey>,
    /// Workers, by id.
    pub workers: HashSet<u64>,
}

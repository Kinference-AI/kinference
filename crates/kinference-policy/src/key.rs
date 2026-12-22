//! The keys of an `InferencePool` and of a Secret, by namespace and name.

use std::fmt;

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

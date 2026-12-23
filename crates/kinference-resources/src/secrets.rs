//! The Secrets that the config stream and the status writer read, and the
//! store that holds them.
//!
//! Secret bytes stay out of [`PolicyIndex`](kinference_policy::resolved::PolicyIndex),
//! which the admin API serves. Nothing here prints a value.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, RwLock};

use k8s_openapi::api::core::v1::Secret;
use kube::ResourceExt;
use tokio::sync::watch;

use kinference_policy::resolved::ObjKey;

/// The data of one Secret. `Debug` prints the keys only.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct SecretData(BTreeMap<String, Vec<u8>>);

/// The data keys of a `kubernetes.io/tls` Secret.
pub const TLS_CERT_KEY: &str = "tls.crt";
pub const TLS_KEY_KEY: &str = "tls.key";

impl SecretData {
    pub fn get(&self, key: &str) -> Option<&[u8]> {
        self.0.get(key).map(Vec::as_slice)
    }

    /// The chain and the key of a certificate Secret. An absent `tls.key`
    /// gives an empty key. `None` without a non-empty UTF-8 `tls.crt`, and
    /// for a `tls.key` that is not UTF-8: gatewayd rejects the whole update
    /// that holds such a secret.
    pub fn certificate(&self) -> Option<(&[u8], &[u8])> {
        let cert = self.get(TLS_CERT_KEY).filter(|cert| !cert.is_empty())?;
        let key = self.get(TLS_KEY_KEY).unwrap_or_default();
        std::str::from_utf8(cert).ok()?;
        std::str::from_utf8(key).ok()?;
        Some((cert, key))
    }
}

impl fmt::Debug for SecretData {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.0.keys()).finish()
    }
}

impl<K: Into<String>, V: Into<Vec<u8>>> FromIterator<(K, V)> for SecretData {
    fn from_iter<I: IntoIterator<Item = (K, V)>>(iter: I) -> Self {
        Self(
            iter.into_iter()
                .map(|(k, v)| (k.into(), v.into()))
                .collect(),
        )
    }
}

/// Every Secret of the watched namespaces, by `(namespace, name)`.
#[derive(Debug, Default)]
pub struct SecretIndex {
    by_key: HashMap<ObjKey, SecretData>,
    /// False until every watched namespace has listed.
    listed: bool,
}

impl SecretIndex {
    /// Build from reflector stores that have completed their initial lists.
    /// Reads `data` only: the API server folds `stringData` into it.
    pub fn build(secrets: &[Arc<Secret>]) -> Self {
        let by_key = secrets
            .iter()
            .filter_map(|s| {
                let data = s
                    .data
                    .iter()
                    .flatten()
                    .map(|(k, v)| (k.as_str(), v.0.as_slice()))
                    .collect();
                Some(((s.namespace()?, s.name_any()), data))
            })
            .collect();
        Self {
            by_key,
            listed: true,
        }
    }

    /// A listed index without a Secret.
    pub fn listed_empty() -> Self {
        Self {
            by_key: HashMap::new(),
            listed: true,
        }
    }

    /// Whether every watched namespace has listed. A [`Self::get`] miss is
    /// only meaningful when true.
    pub fn listed(&self) -> bool {
        self.listed
    }

    pub fn get(&self, namespace: &str, name: &str) -> Option<&SecretData> {
        self.by_key.get(&(namespace.to_string(), name.to_string()))
    }
}

/// The published index: the Secret watch writes it, and the config stream
/// and the status writer read it. A poisoned lock is recovered, since a publish is one pointer swap.
pub struct SecretStore {
    current: RwLock<Arc<SecretIndex>>,
    /// Bumped on every publish.
    generation: watch::Sender<u64>,
}

impl Default for SecretStore {
    fn default() -> Self {
        Self {
            current: RwLock::default(),
            generation: watch::channel(0).0,
        }
    }
}

impl SecretStore {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn snapshot(&self) -> Arc<SecretIndex> {
        self.current
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Wake up whenever an index is published.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.generation.subscribe()
    }

    pub fn publish(&self, index: Arc<SecretIndex>) {
        *self.current.write().unwrap_or_else(|p| p.into_inner()) = index;
        // After the write, so a woken reader sees the new index.
        self.generation.send_modify(|g| *g = g.wrapping_add(1));
    }
}

#[cfg(test)]
mod tests;

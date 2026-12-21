//! The `gateway` section of the config.

use std::collections::HashSet;
use std::net::{Ipv4Addr, SocketAddr};

use serde::Deserialize;

use crate::error::Error;

/// `gateway`: serve the config stream to every gatewayd of the release.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GatewayConfig {
    /// Needs `policy.enabled` and `kubernetes.enabled`.
    #[serde(default)]
    pub enabled: bool,
    /// Cleartext gRPC bind address for `ConfigStream.Watch`.
    #[serde(default = "default_listen")]
    pub listen: SocketAddr,
    /// The namespaces whose Secrets Kinference watches.
    #[serde(default)]
    pub secret_namespaces: Vec<String>,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            listen: default_listen(),
            secret_namespaces: Vec::new(),
        }
    }
}

impl GatewayConfig {
    /// Checks the Secret namespaces. The caller runs it only for an enabled
    /// section.
    pub fn validate(&self) -> Result<(), Error> {
        let mut namespaces = HashSet::new();
        for ns in &self.secret_namespaces {
            if ns.is_empty() || !namespaces.insert(ns.as_str()) {
                return Err(Error::SecretNamespace(ns.clone()));
            }
        }
        Ok(())
    }
}

fn default_listen() -> SocketAddr {
    SocketAddr::from((Ipv4Addr::UNSPECIFIED, 8443))
}

#[cfg(test)]
mod tests;

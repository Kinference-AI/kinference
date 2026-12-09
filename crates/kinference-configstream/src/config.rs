//! The `gateway` section of the config.

use std::collections::{HashMap, HashSet};
use std::net::{Ipv4Addr, SocketAddr};
use std::num::NonZeroU16;

use serde::Deserialize;

use crate::error::{Error, ListenerRef};
use crate::snapshot::{parse_gateway_id, split_namespaced};

/// `gateway`: serve the config stream to the listed gateways.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GatewayConfig {
    /// Needs `policy.enabled` and `kubernetes.enabled`.
    #[serde(default)]
    pub enabled: bool,
    /// Cleartext gRPC bind address for `ConfigStream.Watch`.
    #[serde(default = "default_listen")]
    pub listen: SocketAddr,
    #[serde(default)]
    pub selector: SelectorConfig,
    /// The namespaces whose Secrets Kinference watches.
    #[serde(default)]
    pub secret_namespaces: Vec<String>,
    #[serde(default)]
    pub gateways: Vec<GatewayEntry>,
}

/// `gateway.selector`: the settings of the `kinference_selector` extension
/// that every route runs.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SelectorConfig {
    /// The picker's gRPC target, `host:port`, as gatewayd reaches it.
    #[serde(default)]
    pub service: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GatewayEntry {
    /// `{namespace}/{name}`. A gatewayd names its gateway with
    /// `--client-id`.
    pub name: String,
    #[serde(default)]
    pub listeners: Vec<ListenerEntry>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListenerEntry {
    /// Unique within the gateway.
    pub name: String,
    /// Listeners of one gateway that share a port share one bind.
    pub port: NonZeroU16,
    /// Absent: the listener matches every hostname on its port.
    #[serde(default)]
    pub hostname: Option<String>,
    /// Present: gatewayd terminates TLS on the listener. Listeners of one
    /// gateway that share a port agree on it.
    #[serde(default)]
    pub tls: Option<ListenerTlsEntry>,
    /// `{namespace}/{name}` of the `InferencePool` that the listener serves.
    pub pool: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListenerTlsEntry {
    /// Each `{namespace}/{name}` of a `kubernetes.io/tls` Secret, in a
    /// namespace under `secret_namespaces`. At least one.
    #[serde(default)]
    pub certificate_refs: Vec<String>,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            listen: default_listen(),
            selector: SelectorConfig::default(),
            secret_namespaces: Vec::new(),
            gateways: Vec::new(),
        }
    }
}

impl GatewayConfig {
    /// Checks the selector, the Secret namespaces, the gateways and their
    /// listeners. The caller runs it only for an enabled section.
    pub fn validate(&self) -> Result<(), Error> {
        if self.selector.service.trim().is_empty() {
            return Err(Error::SelectorService);
        }
        let mut namespaces = HashSet::new();
        for ns in &self.secret_namespaces {
            if ns.is_empty() || !namespaces.insert(ns.as_str()) {
                return Err(Error::SecretNamespace(ns.clone()));
            }
        }
        let mut gateways = HashSet::new();
        for gw in &self.gateways {
            let id = parse_gateway_id(&gw.name)?;
            if !gateways.insert(id) {
                return Err(Error::DuplicateGateway(gw.name.clone()));
            }
            gw.validate(&namespaces)?;
        }
        Ok(())
    }
}

impl GatewayEntry {
    fn validate(&self, secret_namespaces: &HashSet<&str>) -> Result<(), Error> {
        let mut names = HashSet::new();
        // Whether the listeners of each port terminate TLS. One port is one
        // bind, and gatewayd gives a bind one protocol.
        let mut tls_ports: HashMap<NonZeroU16, bool> = HashMap::new();
        // `None` is the listener without a hostname. Lowercase, because
        // gatewayd compares hostnames without regard to case.
        let mut hostnames: HashSet<(NonZeroU16, Option<String>)> = HashSet::new();
        for l in &self.listeners {
            let at = || ListenerRef {
                gateway: self.name.clone(),
                listener: l.name.clone(),
            };
            if l.name.is_empty() || !names.insert(l.name.as_str()) {
                return Err(Error::ListenerName(at()));
            }
            if l.hostname.as_deref().is_some_and(|h| !is_hostname(h)) {
                return Err(Error::Hostname(at()));
            }
            let hostname = l.hostname.as_deref().map(str::to_ascii_lowercase);
            if !hostnames.insert((l.port, hostname)) {
                return Err(Error::HostnameConflict(at()));
            }
            if let Some(tls) = &l.tls {
                if tls.certificate_refs.is_empty() {
                    return Err(Error::CertificateRefs(at()));
                }
                for reference in &tls.certificate_refs {
                    let Some((namespace, _)) = split_namespaced(reference) else {
                        return Err(Error::CertificateRef {
                            at: at(),
                            reference: reference.clone(),
                        });
                    };
                    if !secret_namespaces.contains(namespace) {
                        return Err(Error::UnlistedSecretNamespace {
                            at: at(),
                            namespace: namespace.to_string(),
                        });
                    }
                }
            }
            if *tls_ports.entry(l.port).or_insert(l.tls.is_some()) != l.tls.is_some() {
                return Err(Error::ProtocolConflict(at()));
            }
            if split_namespaced(&l.pool).is_none() {
                return Err(Error::PoolName {
                    at: at(),
                    pool: l.pool.clone(),
                });
            }
        }
        Ok(())
    }
}

/// A DNS name, with an optional leading `*.`. gatewayd compares the
/// hostname with a `Host` that has no port, so no other form can match.
fn is_hostname(s: &str) -> bool {
    let name = s.strip_prefix("*.").unwrap_or(s);
    name.len() <= 253
        && name.split('.').all(|label| {
            (1..=63).contains(&label.len())
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                && !label.starts_with('-')
                && !label.ends_with('-')
        })
}

fn default_listen() -> SocketAddr {
    SocketAddr::from((Ipv4Addr::UNSPECIFIED, 8443))
}

#[cfg(test)]
mod tests;

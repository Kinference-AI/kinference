//! The `gateway` section of the config.

use std::net::{Ipv4Addr, SocketAddr};

use serde::Deserialize;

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
    pub gateways: Vec<GatewayEntry>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GatewayEntry {
    /// `{namespace}/{name}`. A gatewayd names its gateway with
    /// `--client-id`.
    pub name: String,
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            listen: default_listen(),
            gateways: Vec::new(),
        }
    }
}

fn default_listen() -> SocketAddr {
    SocketAddr::from((Ipv4Addr::UNSPECIFIED, 8443))
}

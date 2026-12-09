//! The config stream's error type.

use std::fmt;

/// Names one listener in an error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListenerRef {
    pub gateway: String,
    pub listener: String,
}

impl fmt::Display for ListenerRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "gateway {:?}, listener {:?}",
            self.gateway, self.listener
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// An empty `selector.service`.
    SelectorService,
    /// A `secret_namespaces` entry that is empty or repeats.
    SecretNamespace(String),
    /// A gateway name that is not `{namespace}/{name}`.
    GatewayName(String),
    DuplicateGateway(String),
    /// A listener name that is empty or repeats within its gateway.
    ListenerName(ListenerRef),
    /// A hostname that is not a DNS name with an optional leading `*.`.
    Hostname(ListenerRef),
    /// Two listeners on one port with the same hostname, or both without.
    HostnameConflict(ListenerRef),
    TlsUnsupported(ListenerRef),
    /// A pool that is not `{namespace}/{name}`.
    PoolName {
        at: ListenerRef,
        pool: String,
    },
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::SelectorService => write!(f, "selector.service must be set"),
            Self::SecretNamespace(ns) => write!(
                f,
                "secret_namespaces entries must be non-empty and unique, got {ns:?}"
            ),
            Self::GatewayName(name) => write!(
                f,
                "gateway name must be '{{namespace}}/{{name}}', got {name:?}"
            ),
            Self::DuplicateGateway(name) => write!(f, "duplicate gateway name: {name:?}"),
            Self::ListenerName(at) => {
                write!(f, "{at}: name must be non-empty and unique in its gateway")
            }
            Self::Hostname(at) => write!(
                f,
                "{at}: hostname must be a DNS name, with an optional leading '*.'"
            ),
            Self::HostnameConflict(at) => write!(
                f,
                "{at}: another listener on the same port has the same hostname"
            ),
            Self::TlsUnsupported(at) => write!(f, "{at}: tls is not supported yet"),
            Self::PoolName { at, pool } => write!(
                f,
                "{at}: pool must be '{{namespace}}/{{name}}', got {pool:?}"
            ),
        }
    }
}

impl std::error::Error for Error {}

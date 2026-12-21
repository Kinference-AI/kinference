//! In-memory runtime state store for the the gateway. Holds
//! resolved views of binds, listeners, routes, and backends;
//! accepts per-entity updates; stashes objects with unmet references and
//! re-evaluates them when dependencies land. Also holds the fleet state
//! that the control plane sends, in [`fleet`].

pub mod active;
pub mod error;
pub mod event;
pub mod fleet;
pub mod key;
pub mod store;

pub use active::{
    ActiveApiKey, ActiveBackend, ActiveBackendAuth, ActiveBackendKind, ActiveBackendRef,
    ActiveBackendTls, ActiveBind, ActiveDialable, ActiveEndpointSet, ActiveExtensionRef,
    ActiveHttpRoute, ActiveInferencePoolRef, ActiveListener, ActiveOAuth2, ActiveProvider,
    ActiveTls, ActiveTrustRoots, ClientSecret,
};
pub use error::{ApplyReport, StoreError};
pub use event::BindEvent;
pub use fleet::{Destination, FleetView, InferencePool, ProviderDial, Worker, WorkerSet};
pub use key::{
    BackendKey, BindKey, ExtensionKey, InferencePoolKey, ListenerKey, ProviderKey, RegisteredKeys,
    RouteKey, SecretKey,
};
pub use store::{Store, StoreRead};

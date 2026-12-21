//! In-memory runtime state of the gateway: the secrets, the extensions
//! and the providers with their Secrets resolved. Also holds the fleet
//! state that the control plane sends, in [`fleet`].

pub mod active;
pub mod fleet;
pub mod key;
pub mod store;

pub use active::{
    ActiveApiKey, ActiveBackendAuth, ActiveBackendTls, ActiveOAuth2, ActiveProvider,
    ActiveTrustRoots, ClientSecret,
};
pub use fleet::{Destination, FleetView, InferencePool, ProviderDial, Worker, WorkerSet};
pub use key::{ExtensionKey, InferencePoolKey, ProviderKey, RegisteredKeys, SecretKey};
pub use store::{Store, StoreRead};

//! In-memory runtime state of the gateway: the secrets and the
//! providers with their Secrets resolved. Also holds the fleet
//! state that the control plane sends, in [`fleet`], and the types of
//! a provider's dial settings and of a secret, in [`backend`] and
//! [`secret`].

pub mod active;
pub mod backend;
pub mod fleet;
pub mod key;
pub mod models;
pub mod secret;
pub mod store;

pub use active::{
    ActiveApiKey, ActiveBackendAuth, ActiveBackendTls, ActiveOAuth2, ActiveProvider,
    ActiveTrustRoots, ClientSecret,
};
pub use fleet::{Destination, FleetView, InferencePool, ProviderDial, Worker, WorkerSet};
pub use key::{InferencePoolKey, ProviderKey, RegisteredKeys, SecretKey};
pub use models::ClientModel;
pub use store::{Store, StoreRead};

//! The gateway's data-plane runtime. It accepts connections on the
//! caller's listener, picks a destination for each request from the
//! state of a `gateway_state::Store`, and forwards the request.

mod accept;
mod error;
mod gateway;
pub mod metrics;
mod pick;
mod proxy;

pub use error::RuntimeError;
pub use gateway::Gateway;
pub use gateway_drain as drain;
pub use gateway_extension as extension;
pub use metrics::Metrics;
pub use pick::{PickRuntime, PickSettings, TenantLabels};
pub use proxy::http::HttpClient;

//! Data-plane side of the control-plane stream: consume
//! `ConfigUpdate` batches and apply them to a `gateway_state::Store`
//! via its existing incremental API.

pub mod apply;
mod blocks;
pub mod client;
pub mod convert;
pub mod error;
pub mod fleet;
mod load;

pub use apply::{Affected, ApplyOutcome, apply_update};
pub use client::{endpoint, run};
pub use error::Error;

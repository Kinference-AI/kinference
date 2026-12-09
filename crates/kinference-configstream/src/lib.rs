//! The config stream: `ConfigStream.Watch`, which gatewayd takes all of its
//! config from.
//!
//! The one Kinference crate that depends on a gateway crate.
//!
//! - [`config`][]: `GatewayConfig`, the `gateway` section of the config.
//! - [`error`][]: the crate's error type.
//! - [`server`][]: `ServerState`, `spawn`, which serves `Watch`, and
//!   `spawn_publisher`, which fills the state from the policy snapshot, the
//!   fleet and the Secret store. The only module that uses `tonic`.
//! - [`snapshot`][]: `Snapshot`, the resources of one gateway, and `diff`
//!   between two snapshots.
//! - [`translate`](mod@translate): the pure function from the config
//!   section, the policy snapshot, the registered workers, the watched
//!   `GatewayBackend` objects and the watched Secrets to one snapshot for
//!   each configured gateway.

pub mod config;
pub mod error;
#[cfg(test)]
mod fixtures;
pub mod server;
pub mod snapshot;
pub mod translate;

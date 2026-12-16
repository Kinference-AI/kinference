//! The config stream: `ConfigStream.Watch`, which gatewayd takes all of its
//! config from.
//!
//! The one Kinference crate that depends on a gateway crate.
//!
//! - [`config`][]: `GatewayConfig` and `DataPlaneConfig`, the `gateway`
//!   and `data_plane` sections of the config.
//! - [`error`][]: the crate's error type.
//! - [`server`][]: `ServerState`, `spawn`, which serves `Watch`, and
//!   `spawn_publisher`, which fills the state from the policy snapshot, the
//!   fleet and the Secret store. The only module that uses `tonic`.
//! - [`snapshot`][]: `Snapshot`, the resources that every gatewayd
//!   receives, and `diff` between two snapshots.
//! - [`translate`](mod@translate): the pure function from the `data_plane`
//!   section, the policy snapshot, the registered workers and the watched
//!   Secrets to the one snapshot.

pub mod config;
pub mod error;
#[cfg(test)]
mod fixtures;
pub mod server;
pub mod snapshot;
pub mod translate;

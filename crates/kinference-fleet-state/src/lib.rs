//! The read side of the fleet: the state that a pick reads and commits
//! into, and the picker that ranks the workers from that state. The crate
//! spawns no task and depends on no `zmq` or HTTP client.
//!
//! - [`blocks`][]: `BlockFeed`, the writer of a pool's index.
//! - [`gauges`][]: the collector for worker and index gauges.
//! - [`handles`][]: `FleetHandles`.
//! - [`inflight`][]: picks and prefixes not yet observed.
//! - [`metrics`][]: the helpers that register a family.
//! - [`models`][]: `ModelIndex`.
//! - [`picker`][]: the wait-time predictor and the top-K picker. Pure.
//! - [`pool`][]: `PoolSpec`, `Pool`, `PoolMap` and `PoolRegistry`.
//! - [`profile`][]: the tuning of a pool.
//! - [`samples`][]: `MetricsRegistry`, each worker's last load sample.
//! - `sync`: lock helpers that recover from poisoning.
//! - [`workers`][]: `WorkerRegistry` and its entries.

pub mod blocks;
pub mod gauges;
pub mod handles;
pub mod inflight;
pub mod metrics;
pub mod models;
pub mod picker;
pub mod pool;
pub mod profile;
pub mod samples;
mod sync;
pub mod workers;

pub use handles::FleetHandles;

//! Applies the stream's worker load to the fleet's store of load samples.
//!
//! The applier reads the pool registry and writes the samples, and never
//! takes the store's lock.

use std::collections::HashSet;
use std::time::{Duration, Instant};

use gateway_state::FleetView;
use kinference_configstream_proto::v1 as pb;
use kinference_fleet_state::samples::MetricsSample;

/// Stores the load of one update. Each sample gets the time of its scrape
/// on this process's clock: the arrival minus the age that the control
/// plane named. Drops the load of a worker that no pool has registered.
pub(crate) fn apply(fleet: &FleetView, loads: &[pb::WorkerLoadUpsert]) {
    if loads.is_empty() {
        return;
    }
    let known: HashSet<u64> = fleet
        .handles
        .pools
        .snapshot()
        .iter()
        .flat_map(|pool| pool.registry.ids())
        .collect();
    let now = Instant::now();
    for load in loads.iter().filter(|load| known.contains(&load.worker_id)) {
        let age = Duration::from_millis(load.age_ms.into());
        fleet.handles.scrape.put(
            load.worker_id,
            MetricsSample {
                waiting: load.waiting,
                running: load.running,
                swapped: load.swapped,
                kv_cache_usage: load.kv_cache_usage,
                waiting_mean: load.waiting_mean,
                kv_cache_usage_mean: load.kv_cache_usage_mean,
                completion_rate_per_sec: load.completion_rate_per_sec,
                scraped_at: Some(now.checked_sub(age).unwrap_or(now)),
                ..Default::default()
            },
        );
    }
}

#[cfg(test)]
mod tests;

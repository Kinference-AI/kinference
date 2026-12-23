//! The worker load of one `Watch` stream.
//!
//! A stream keeps the latest sample of each worker and sends the samples
//! of the workers that it has sent, in one update for each tick. A worker
//! that the stream sends for the first time starts from the sample that
//! the store holds.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use kinference_configstream_proto::v1 as pb;
use kinference_fleet_state::samples::{LoadSink, MetricsRegistry, MetricsSample};
use kinference_policy::PoolKey;
use parking_lot::Mutex;

const LOAD_INTERVAL: Duration = Duration::from_secs(1);

/// Where the streams read worker load from.
#[derive(Clone)]
pub struct LoadSource {
    scrape: Arc<MetricsRegistry>,
    interval: Duration,
}

impl LoadSource {
    pub fn new(scrape: Arc<MetricsRegistry>) -> Self {
        Self {
            scrape,
            interval: LOAD_INTERVAL,
        }
    }

    #[cfg(test)]
    pub(super) fn with_interval(mut self, interval: Duration) -> Self {
        self.interval = interval;
        self
    }
}

/// A source without a sample, for a server that sends no load.
impl Default for LoadSource {
    fn default() -> Self {
        Self::new(Arc::new(MetricsRegistry::new()))
    }
}

/// The latest sample of each worker since the stream's last tick.
#[derive(Default)]
struct Latest(Mutex<HashMap<u64, MetricsSample>>);

impl LoadSink for Latest {
    fn stored(&self, worker_id: u64, sample: &MetricsSample) {
        self.0.lock().insert(worker_id, *sample);
    }
}

/// One stream's worker load.
pub(super) struct StreamLoad {
    source: LoadSource,
    latest: Arc<Latest>,
}

impl StreamLoad {
    pub(super) fn new(source: LoadSource) -> Self {
        let latest = Arc::new(Latest::default());
        let as_sink: Arc<dyn LoadSink> = latest.clone();
        source.scrape.add_sink(&as_sink);
        Self { source, latest }
    }

    pub(super) fn interval(&self) -> Duration {
        self.source.interval
    }

    /// Queues the worker's stored sample. A sample that the scrape stored
    /// since the last tick stays, because it is the newer one.
    pub(super) fn seed(&self, worker: u64) {
        if let Some(sample) = self.source.scrape.sample(worker) {
            self.latest.0.lock().entry(worker).or_insert(sample);
        }
    }

    pub(super) fn forget(&self, worker: u64) {
        self.latest.0.lock().remove(&worker);
    }

    /// The update of one tick: the queued load of the workers in `sent`.
    /// Drops the load of every other worker, whose upsert the stream has
    /// not sent.
    pub(super) fn take(&self, sent: &HashMap<u64, PoolKey>) -> Option<pb::ConfigUpdate> {
        let latest = std::mem::take(&mut *self.latest.0.lock());
        let now = Instant::now();
        let mut upserts: Vec<pb::Upsert> = latest
            .into_iter()
            .filter(|(worker, _)| sent.contains_key(worker))
            .filter_map(|(worker, sample)| worker_load(worker, &sample, now))
            .collect();
        if upserts.is_empty() {
            return None;
        }
        upserts.sort_by_key(|upsert| match &upsert.body {
            Some(pb::upsert::Body::WorkerLoad(load)) => load.worker_id,
            _ => 0,
        });
        Some(pb::ConfigUpdate {
            upserts,
            removes: Vec::new(),
            sync_complete: false,
            block_batches: Vec::new(),
        })
    }
}

/// `None` for a sample without a scrape time, whose age nothing can tell.
fn worker_load(worker_id: u64, sample: &MetricsSample, now: Instant) -> Option<pb::Upsert> {
    let age = now.saturating_duration_since(sample.scraped_at?);
    Some(pb::Upsert {
        body: Some(pb::upsert::Body::WorkerLoad(pb::WorkerLoadUpsert {
            worker_id,
            waiting: sample.waiting,
            running: sample.running,
            swapped: sample.swapped,
            kv_cache_usage: sample.kv_cache_usage,
            waiting_mean: sample.waiting_mean,
            kv_cache_usage_mean: sample.kv_cache_usage_mean,
            completion_rate_per_sec: sample.completion_rate_per_sec,
            age_ms: u32::try_from(age.as_millis()).unwrap_or(u32::MAX),
        })),
    })
}

#[cfg(test)]
mod tests;

//! The store of load samples: each worker's last scrape of `/metrics`, the
//! windowed values over the scrapes, and the worker's served models.

use std::sync::{Arc, RwLock, Weak};
use std::time::{Duration, Instant};

use dashmap::DashMap;

use crate::sync::{read, write};

#[derive(Clone, Copy, Debug, Default)]
pub struct MetricsSample {
    pub waiting: u32,
    pub running: u32,
    pub swapped: u32,
    pub kv_cache_usage: f32,
    /// `waiting`, averaged over `COMPLETION_RATE_WINDOW`.
    ///
    /// What the policy's `queuedPrompts` predicate reads. The picker uses the
    /// instantaneous `waiting`, since it predicts a dispatch happening now.
    pub waiting_mean: f32,
    /// `kv_cache_usage`, averaged over the same window. What `kvCacheUsage`
    /// reads. Still a 0.0..1.0 ratio.
    pub kv_cache_usage_mean: f32,
    /// Cumulative successful-completion counter at the time of this scrape
    /// (sum across all label combinations matching `model_label`). The
    /// per-sec rate is derived from the delta against the previous sample.
    pub completions_total: u64,
    /// Successfully-completed requests per second, averaged over a sliding
    /// window (see `COMPLETION_RATE_WINDOW`), since a single-tick delta is
    /// usually 0 under low load. `0.0` until there are two samples, or when
    /// the engine lacks the counter.
    pub completion_rate_per_sec: f32,
    /// Cumulative prefix-cache hit counter (vLLM
    /// `prefix_cache_hits_total`). `0` when the engine doesn't expose it
    /// (older vLLM, SGLang).
    pub prefix_cache_hits_total: u64,
    /// Cumulative prefix-cache query counter (vLLM
    /// `prefix_cache_queries_total`). Pair with `prefix_cache_hits_total`
    /// to derive the windowed rate. `0` when the engine doesn't expose
    /// this metric.
    pub prefix_cache_queries_total: u64,
    /// Engine-reported prefix-cache hit rate, 0..1. Sourced from:
    ///   - vLLM counter pair: `Δhits / Δqueries` over the same window as
    ///     `completion_rate_per_sec`;
    ///   - SGLang gauge `sglang:cache_hit_rate`, verbatim.
    ///
    /// `0.0` when neither source is present (older engine, cold start
    /// before two samples accumulated, or zero queries in the window).
    pub prefix_cache_hit_rate: f32,
    pub scraped_at: Option<Instant>,
}

/// One entry from `/v1/models`'s `data[]`, with only the fields we use.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ModelEntry {
    /// `data[*].id`.
    pub name: String,
    /// `data[*].max_model_len`. `None` when the engine omitted it (some
    /// embedding-only models don't carry it).
    pub max_model_len: Option<u32>,
}

/// Worker-scoped cache of the engine's `/v1/models` response.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ModelsInfo {
    pub models: Vec<ModelEntry>,
}

/// Sliding-window samples of `completions_total` per worker, for
/// `completion_rate_per_sec`.
#[derive(Clone, Debug, Default)]
struct CompletionHistory {
    /// `(scraped_at, completions_total)` from each successful scrape. Bounded
    /// by both count and age; see `COMPLETION_RATE_WINDOW`.
    samples: std::collections::VecDeque<(Instant, u64)>,
}

/// Per-worker sliding-window history of vLLM's prefix-cache counters, like
/// `CompletionHistory`, so the hit rate is `Δhits / Δqueries` over the window.
#[derive(Clone, Debug, Default)]
struct PrefixCacheHistory {
    /// `(scraped_at, hits_total, queries_total)` from each scrape that
    /// found the vLLM counter pair. Empty for SGLang and pre-0.6 vLLM.
    samples: std::collections::VecDeque<(Instant, u64, u64)>,
}

/// Per-worker sliding-window history of the two saturation gauges, which are
/// averaged rather than differentiated.
///
/// `num_requests_waiting` is bursty, so a policy threshold on the
/// instantaneous value would react to transients; the mean makes it mean
/// sustained pressure. `kv_cache_usage` shares the window for consistency.
#[derive(Clone, Debug, Default)]
struct GaugeHistory {
    /// `(scraped_at, waiting, kv_cache_usage)`, over `COMPLETION_RATE_WINDOW`.
    samples: std::collections::VecDeque<(Instant, u32, f32)>,
}

/// Sliding window for the windowed rates and means. Long enough that 1 req
/// every 10s registers (~0.1 req/s), short enough to track load changes.
const COMPLETION_RATE_WINDOW: Duration = Duration::from_secs(30);

/// A reader of every sample that the scrape stores.
pub trait LoadSink: Send + Sync {
    /// Runs on the task that stored `sample`, with the windowed fields
    /// filled. Must not block.
    fn stored(&self, worker_id: u64, sample: &MetricsSample);
}

pub struct MetricsRegistry {
    by_worker: DashMap<u64, MetricsSample>,
    /// `/v1/models` data, refreshed less often than `by_worker`. Cloned out on
    /// read so no DashMap ref is held across an await.
    models_by_worker: DashMap<u64, ModelsInfo>,
    /// Completion-counter history, for the windowed rate.
    completion_history: DashMap<u64, CompletionHistory>,
    /// vLLM prefix-cache counter history, for the windowed hit rate.
    prefix_cache_history: DashMap<u64, PrefixCacheHistory>,
    /// Saturation gauge history, for the windowed means.
    gauge_history: DashMap<u64, GaugeHistory>,
    sinks: RwLock<Vec<Weak<dyn LoadSink>>>,
    startup: Instant,
}

impl Default for MetricsRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl MetricsRegistry {
    pub fn new() -> Self {
        Self {
            by_worker: DashMap::new(),
            models_by_worker: DashMap::new(),
            completion_history: DashMap::new(),
            prefix_cache_history: DashMap::new(),
            gauge_history: DashMap::new(),
            sinks: RwLock::default(),
            startup: Instant::now(),
        }
    }

    /// The sink receives samples until its last `Arc` drops.
    pub fn add_sink(&self, sink: &Arc<dyn LoadSink>) {
        let mut sinks = write(&self.sinks);
        sinks.retain(|s| s.strong_count() > 0);
        sinks.push(Arc::downgrade(sink));
    }

    /// Push the latest scrape sample into the per-worker history and return
    /// the windowed `completion_rate_per_sec`: the slope over the samples in
    /// the window, so a single sample yields 0.0 and two samples 30s apart
    /// yield `(c2 - c1) / 30`.
    fn record_and_compute_rate(&self, worker_id_num: u64, now: Instant, counter: u64) -> f32 {
        let mut entry = self.completion_history.entry(worker_id_num).or_default();
        let hist = entry.value_mut();
        hist.samples.push_back((now, counter));
        // Evict anything older than the window (always keep at least one
        // sample so an idle worker doesn't end up with an empty deque).
        while hist.samples.len() > 1
            && hist
                .samples
                .front()
                .is_some_and(|s| now.saturating_duration_since(s.0) > COMPLETION_RATE_WINDOW)
        {
            hist.samples.pop_front();
        }
        if hist.samples.len() < 2 {
            return 0.0;
        }
        let (Some(&(t0, c0)), Some(&(t1, c1))) = (hist.samples.front(), hist.samples.back()) else {
            return 0.0;
        };
        let dt = t1.saturating_duration_since(t0).as_secs_f64();
        if dt <= 0.0 {
            return 0.0;
        }
        // saturating_sub handles counter resets on engine restart.
        let delta = c1.saturating_sub(c0);
        (delta as f64 / dt) as f32
    }

    /// Push the latest scrape into the per-worker prefix-cache history
    /// and return the windowed hit rate, `Δhits / Δqueries`. `0.0` until there
    /// are two samples, or when no queries occurred in the window.
    fn record_and_compute_hit_rate(
        &self,
        worker_id_num: u64,
        now: Instant,
        hits: u64,
        queries: u64,
    ) -> f32 {
        let mut entry = self.prefix_cache_history.entry(worker_id_num).or_default();
        let hist = entry.value_mut();
        hist.samples.push_back((now, hits, queries));
        while hist.samples.len() > 1
            && hist
                .samples
                .front()
                .is_some_and(|s| now.saturating_duration_since(s.0) > COMPLETION_RATE_WINDOW)
        {
            hist.samples.pop_front();
        }
        if hist.samples.len() < 2 {
            return 0.0;
        }
        let (Some(&(_, h0, q0)), Some(&(_, h1, q1))) = (hist.samples.front(), hist.samples.back())
        else {
            return 0.0;
        };
        let dh = h1.saturating_sub(h0);
        let dq = q1.saturating_sub(q0);
        if dq == 0 {
            return 0.0;
        }
        // Clamp to [0, 1] against counter quirks.
        ((dh as f64 / dq as f64) as f32).clamp(0.0, 1.0)
    }

    /// Push this scrape's saturation gauges into the per-worker history and
    /// return their means over the window.
    ///
    /// A mean rather than a max (which would extend a blip across the
    /// window) or a median (which would erase a real but short spike).
    ///
    /// A single sample is a valid mean, so there is no `0.0` warm-up that
    /// would make a new worker look idle.
    fn record_and_compute_means(
        &self,
        worker_id_num: u64,
        now: Instant,
        waiting: u32,
        kv_cache_usage: f32,
    ) -> (f32, f32) {
        let mut entry = self.gauge_history.entry(worker_id_num).or_default();
        let hist = entry.value_mut();
        hist.samples.push_back((now, waiting, kv_cache_usage));
        while hist.samples.len() > 1
            && hist
                .samples
                .front()
                .is_some_and(|s| now.saturating_duration_since(s.0) > COMPLETION_RATE_WINDOW)
        {
            hist.samples.pop_front();
        }
        let n = hist.samples.len() as f64;
        let (qs, ks) = hist.samples.iter().fold((0.0f64, 0.0f64), |(q, k), s| {
            (q + s.1 as f64, k + s.2 as f64)
        });
        ((qs / n) as f32, ((ks / n) as f32).clamp(0.0, 1.0))
    }

    /// Fills the windowed fields of `sample`, stores it as the latest and
    /// offers it to the sinks.
    pub fn record(&self, worker_id_num: u64, mut sample: MetricsSample) {
        if let Some(now) = sample.scraped_at {
            let (qm, km) = self.record_and_compute_means(
                worker_id_num,
                now,
                sample.waiting,
                sample.kv_cache_usage,
            );
            sample.waiting_mean = qm;
            sample.kv_cache_usage_mean = km;
            sample.completion_rate_per_sec =
                self.record_and_compute_rate(worker_id_num, now, sample.completions_total);
            // The counter pair uses our window, so it wins over the gauge.
            if sample.prefix_cache_queries_total > 0 {
                sample.prefix_cache_hit_rate = self.record_and_compute_hit_rate(
                    worker_id_num,
                    now,
                    sample.prefix_cache_hits_total,
                    sample.prefix_cache_queries_total,
                );
            }
        }
        self.by_worker.insert(worker_id_num, sample);
        for sink in read(&self.sinks).iter().filter_map(Weak::upgrade) {
            sink.stored(worker_id_num, &sample);
        }
    }

    /// Stores `sample` as given, for a process that receives its samples
    /// instead of scraping them. Fills no windowed field and offers the
    /// sample to no sink.
    pub fn put(&self, worker_id_num: u64, sample: MetricsSample) {
        self.by_worker.insert(worker_id_num, sample);
    }

    pub fn latest(&self, worker_id_num: u64) -> MetricsSample {
        self.sample(worker_id_num).unwrap_or_default()
    }

    /// The last successful scrape, or `None` if this worker has never been
    /// scraped. Unlike [`Self::latest`], which returns an all-zero (idle)
    /// sample, so use this for decisions.
    pub fn sample(&self, worker_id_num: u64) -> Option<MetricsSample> {
        self.by_worker.get(&worker_id_num).map(|e| *e.value())
    }

    /// Record `sample` as this worker's latest scrape. Test-only.
    #[cfg(any(test, feature = "test-util"))]
    pub fn record_sample_for_test(&self, worker_id_num: u64, sample: MetricsSample) {
        self.by_worker.insert(worker_id_num, sample);
    }

    /// Returns whether the worker's list changed.
    pub fn record_models(&self, worker_id_num: u64, info: ModelsInfo) -> bool {
        let changed = self
            .models_by_worker
            .get(&worker_id_num)
            .is_none_or(|prev| *prev != info);
        if changed {
            self.models_by_worker.insert(worker_id_num, info);
        }
        changed
    }

    /// Snapshot of the worker's served-models list. Empty `Default` when
    /// the worker isn't being scraped for /v1/models (no http_url) or no
    /// refresh has yet succeeded.
    pub fn models(&self, worker_id_num: u64) -> ModelsInfo {
        self.models_by_worker
            .get(&worker_id_num)
            .map(|e| e.value().clone())
            .unwrap_or_default()
    }

    /// Drop all per-worker state for a removed worker, so a replacement
    /// doesn't inherit its history.
    pub fn forget(&self, worker_id_num: u64) {
        self.by_worker.remove(&worker_id_num);
        self.gauge_history.remove(&worker_id_num);
        self.models_by_worker.remove(&worker_id_num);
        self.completion_history.remove(&worker_id_num);
        self.prefix_cache_history.remove(&worker_id_num);
    }

    /// Milliseconds since the last successful scrape for this worker. If the
    /// worker has never been scraped (no `metrics_url`, or every attempt has
    /// failed), returns the time elapsed since kinference started.
    pub fn age_ms_for(&self, worker_id_num: u64) -> u64 {
        let now = Instant::now();
        match self
            .by_worker
            .get(&worker_id_num)
            .and_then(|e| e.value().scraped_at)
        {
            Some(t) => now.saturating_duration_since(t).as_millis() as u64,
            None => now.saturating_duration_since(self.startup).as_millis() as u64,
        }
    }
}

#[cfg(test)]
mod tests;

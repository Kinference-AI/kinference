use std::sync::Mutex;

use super::*;

/// The mean damps a spike; the raw gauge does not. One spike in thirty idle
/// samples lands far below one sustained prompt.
#[test]
fn a_queue_spike_is_damped_by_the_window_but_a_sustained_queue_is_not() {
    let reg = MetricsRegistry::new();
    let t0 = Instant::now();
    let tick = |n: u32| t0 + Duration::from_secs(n as u64);

    // 29 idle seconds and one spike to 5.
    let mut spike = 0.0;
    for i in 0..30 {
        let waiting = if i == 14 { 5 } else { 0 };
        spike = reg.record_and_compute_means(1, tick(i), waiting, 0.0).0;
    }
    assert!(
        spike > 0.0 && spike < 0.5,
        "one spike in 30 samples must be well under a single sustained prompt, got {spike}"
    );

    // A different worker, genuinely backed up the whole window.
    let mut sustained = 0.0;
    for i in 0..30 {
        sustained = reg.record_and_compute_means(2, tick(i), 5, 0.0).0;
    }
    assert!(
        (sustained - 5.0).abs() < 0.01,
        "a queue of 5 held for the window reads ~5, got {sustained}"
    );

    // And the separation is what a threshold exploits: `greaterThan: 1` admits
    // the spiky worker and drops the backed-up one.
    assert!(spike < 1.0 && sustained > 1.0, "{spike} vs {sustained}");
}

/// A single sample is a valid mean, with no warm-up zero.
///
/// Unlike the rates, which need two points, so a new saturated worker doesn't
/// read as idle.
#[test]
fn the_first_sample_is_already_a_usable_mean() {
    let reg = MetricsRegistry::new();
    let (q, kv) = reg.record_and_compute_means(1, Instant::now(), 7, 0.93);
    assert_eq!(q, 7.0, "no two-sample floor");
    assert!((kv - 0.93).abs() < 1e-6, "got {kv}");
}

/// Samples older than the window leave, so the mean tracks a recovery.
#[test]
fn the_window_evicts_so_a_recovered_worker_stops_reading_saturated() {
    let reg = MetricsRegistry::new();
    let t0 = Instant::now();
    // Saturated for a full window...
    for i in 0..30 {
        reg.record_and_compute_means(1, t0 + Duration::from_secs(i), 10, 0.99);
    }
    // ...then idle for longer than the window.
    let mut q = f32::NAN;
    let mut kv = f32::NAN;
    for i in 31..=70 {
        let (a, b) = reg.record_and_compute_means(1, t0 + Duration::from_secs(i), 0, 0.0);
        q = a;
        kv = b;
    }
    assert_eq!(q, 0.0, "the saturated samples must have aged out, got {q}");
    assert_eq!(kv, 0.0, "got {kv}");
}

/// `forget` drops the history too.
///
/// So a replacement worker doesn't inherit its predecessor's readings.
#[test]
fn forgetting_a_worker_clears_its_window() {
    let reg = MetricsRegistry::new();
    let t0 = Instant::now();
    for i in 0..30 {
        reg.record_and_compute_means(1, t0 + Duration::from_secs(i), 10, 0.99);
    }
    reg.forget(1);
    let (q, kv) = reg.record_and_compute_means(1, t0 + Duration::from_secs(30), 0, 0.0);
    assert_eq!(q, 0.0, "history survived forget(), got {q}");
    assert_eq!(kv, 0.0, "got {kv}");
}

/// A worker that has never been scraped is unknown, not idle. `latest` still
/// flattens it to zeros for display; `sample` is what decisions read.
#[test]
fn sample_is_none_until_the_first_scrape() {
    let reg = MetricsRegistry::new();
    assert!(reg.sample(7).is_none());
    assert_eq!(reg.latest(7).waiting_mean, 0.0);
    reg.record_sample_for_test(
        7,
        MetricsSample {
            waiting_mean: 2.5,
            scraped_at: Some(Instant::now()),
            ..Default::default()
        },
    );
    assert_eq!(reg.sample(7).map(|s| s.waiting_mean), Some(2.5));
}

/// `record_models` reports a change of a name or of a context length, and
/// no change for the same list.
#[test]
fn record_models_reports_a_change() {
    let registry = MetricsRegistry::new();
    let info = |len| ModelsInfo {
        models: vec![ModelEntry {
            name: "m".into(),
            max_model_len: len,
        }],
    };

    assert!(registry.record_models(1, info(Some(4096))));
    assert!(!registry.record_models(1, info(Some(4096))));
    assert!(registry.record_models(1, info(Some(8192))));
    assert_eq!(registry.models(1), info(Some(8192)));
}

#[derive(Default)]
struct Recorder(Mutex<Vec<(u64, MetricsSample)>>);

impl LoadSink for Recorder {
    fn stored(&self, worker_id: u64, sample: &MetricsSample) {
        self.0.lock().unwrap().push((worker_id, *sample));
    }
}

/// A sink receives each recorded sample as the registry stored it, with
/// the windowed means filled.
#[test]
fn a_sink_receives_the_stored_sample() {
    let registry = MetricsRegistry::new();
    let recorder = Arc::new(Recorder::default());
    let sink: Arc<dyn LoadSink> = recorder.clone();
    registry.add_sink(&sink);

    let t0 = Instant::now();
    let scrape = |at, waiting| MetricsSample {
        waiting,
        kv_cache_usage: 0.5,
        scraped_at: Some(at),
        ..Default::default()
    };
    registry.record(7, scrape(t0, 2));
    registry.record(7, scrape(t0 + Duration::from_secs(1), 4));

    let seen = recorder.0.lock().unwrap();
    assert_eq!(seen.len(), 2);
    let (worker, last) = seen[1];
    assert_eq!(worker, 7);
    assert_eq!(last.waiting, 4);
    assert_eq!(last.waiting_mean, 3.0);
    assert_eq!(last.kv_cache_usage_mean, 0.5);
    assert_eq!(registry.sample(7).map(|s| s.waiting_mean), Some(3.0));
}

/// The registry holds a sink weakly, and a record after the sink's drop
/// reaches the sinks that are left.
#[test]
fn a_dropped_sink_receives_nothing() {
    let registry = MetricsRegistry::new();
    let dropped: Arc<dyn LoadSink> = Arc::new(Recorder::default());
    registry.add_sink(&dropped);
    drop(dropped);
    let recorder = Arc::new(Recorder::default());
    let sink: Arc<dyn LoadSink> = recorder.clone();
    registry.add_sink(&sink);

    registry.record(
        1,
        MetricsSample {
            scraped_at: Some(Instant::now()),
            ..Default::default()
        },
    );

    assert_eq!(recorder.0.lock().unwrap().len(), 1);
    assert_eq!(read(&registry.sinks).len(), 1);
}

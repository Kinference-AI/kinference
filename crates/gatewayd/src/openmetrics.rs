//! Writes the families of a `prometheus` registry as `OpenMetrics` text,
//! without the closing `# EOF` line.
//!
//! The `prometheus` crate writes only the Prometheus text format, where a
//! counter's `TYPE` line names the sample. `OpenMetrics` names the family
//! there, which is the sample's name without `_total`.

use std::fmt::Write;

use prometheus::proto::{LabelPair, Metric, MetricFamily, MetricType};

const TOTAL: &str = "_total";

pub fn encode(families: &[MetricFamily], out: &mut String) {
    for family in families {
        let name = family.name();
        match family.get_field_type() {
            MetricType::COUNTER => match name.strip_suffix(TOTAL) {
                Some(base) => {
                    header(out, base, family.help(), "counter");
                    for metric in family.get_metric() {
                        sample(out, name, metric, None, metric.get_counter().get_value());
                    }
                }
                // A counter sample must end in `_total`, so a counter under
                // another name goes out untyped.
                None => {
                    header(out, name, family.help(), "unknown");
                    for metric in family.get_metric() {
                        sample(out, name, metric, None, metric.get_counter().get_value());
                    }
                }
            },
            MetricType::GAUGE => {
                header(out, name, family.help(), "gauge");
                for metric in family.get_metric() {
                    sample(out, name, metric, None, metric.get_gauge().get_value());
                }
            }
            MetricType::HISTOGRAM => {
                header(out, name, family.help(), "histogram");
                for metric in family.get_metric() {
                    histogram(out, name, metric);
                }
            }
            // The fleet state and the router register neither kind.
            MetricType::SUMMARY | MetricType::UNTYPED => {}
        }
    }
}

fn header(out: &mut String, name: &str, help: &str, kind: &str) {
    let _ = writeln!(out, "# HELP {name} {}", escape(help));
    let _ = writeln!(out, "# TYPE {name} {kind}");
}

fn histogram(out: &mut String, name: &str, metric: &Metric) {
    let histogram = metric.get_histogram();
    let bucket = format!("{name}_bucket");
    for b in histogram.get_bucket() {
        let le = float(b.upper_bound());
        sample(out, &bucket, metric, Some(&le), b.cumulative_count() as f64);
    }
    let count = histogram.get_sample_count();
    sample(out, &bucket, metric, Some("+Inf"), count as f64);
    sample(
        out,
        &format!("{name}_sum"),
        metric,
        None,
        histogram.get_sample_sum(),
    );
    sample(out, &format!("{name}_count"), metric, None, count as f64);
}

fn sample(out: &mut String, name: &str, metric: &Metric, le: Option<&str>, value: f64) {
    out.push_str(name);
    let labels = metric.get_label();
    if !labels.is_empty() || le.is_some() {
        out.push('{');
        let pairs = labels
            .iter()
            .map(|l: &LabelPair| (l.name(), l.value()))
            .chain(le.map(|le| ("le", le)));
        for (i, (label, value)) in pairs.enumerate() {
            if i > 0 {
                out.push(',');
            }
            let _ = write!(out, "{label}=\"{}\"", escape(value));
        }
        out.push('}');
    }
    let _ = writeln!(out, " {value}");
}

/// A whole number keeps its `.0`, as `OpenMetrics` writes a bucket's bound.
fn float(value: f64) -> String {
    if value.is_finite() && value.fract() == 0.0 {
        format!("{value:.1}")
    } else {
        value.to_string()
    }
}

fn escape(text: &str) -> String {
    text.replace('\\', "\\\\")
        .replace('\n', "\\n")
        .replace('"', "\\\"")
}

#[cfg(test)]
mod tests {
    use prometheus::{Histogram, HistogramOpts, IntCounterVec, IntGauge, Opts, Registry};

    use super::*;

    fn encoded(registry: &Registry) -> String {
        let mut out = String::new();
        encode(&registry.gather(), &mut out);
        out
    }

    /// A counter's family loses `_total`, and its sample keeps it.
    #[test]
    fn a_counter_names_its_family_without_total() {
        let registry = Registry::new();
        let picks =
            IntCounterVec::new(Opts::new("kinference_picks_total", "Picks."), &["api"]).unwrap();
        registry.register(Box::new(picks.clone())).unwrap();
        picks.with_label_values(&["chat"]).inc_by(0);

        assert_eq!(
            encoded(&registry),
            "# HELP kinference_picks Picks.\n\
             # TYPE kinference_picks counter\n\
             kinference_picks_total{api=\"chat\"} 0\n"
        );
    }

    /// A counter whose name does not end in `_total` goes out as unknown.
    #[test]
    fn a_counter_without_total_is_unknown() {
        let registry = Registry::new();
        let count =
            IntCounterVec::new(Opts::new("kinference_itl_ms_count", "Gaps."), &["model"]).unwrap();
        registry.register(Box::new(count.clone())).unwrap();
        count.with_label_values(&["m"]).inc();

        assert_eq!(
            encoded(&registry),
            "# HELP kinference_itl_ms_count Gaps.\n\
             # TYPE kinference_itl_ms_count unknown\n\
             kinference_itl_ms_count{model=\"m\"} 1\n"
        );
    }

    /// A histogram has its buckets, the `+Inf` bucket, the sum and the count.
    #[test]
    fn a_histogram_ends_with_the_inf_bucket() {
        let registry = Registry::new();
        let wait = Histogram::with_opts(
            HistogramOpts::new("kinference_pick_duration_ms", "Pick time.").buckets(vec![1.0, 2.5]),
        )
        .unwrap();
        registry.register(Box::new(wait.clone())).unwrap();
        wait.observe(2.0);
        wait.observe(7.0);

        assert_eq!(
            encoded(&registry),
            "# HELP kinference_pick_duration_ms Pick time.\n\
             # TYPE kinference_pick_duration_ms histogram\n\
             kinference_pick_duration_ms_bucket{le=\"1.0\"} 0\n\
             kinference_pick_duration_ms_bucket{le=\"2.5\"} 1\n\
             kinference_pick_duration_ms_bucket{le=\"+Inf\"} 2\n\
             kinference_pick_duration_ms_sum 9\n\
             kinference_pick_duration_ms_count 2\n"
        );
    }

    /// A gauge has the same lines as in the Prometheus text format.
    #[test]
    fn a_gauge_keeps_its_name() {
        let registry = Registry::new();
        let workers = IntGauge::new("kinference_workers", "Workers.").unwrap();
        registry.register(Box::new(workers.clone())).unwrap();
        workers.set(3);

        assert_eq!(
            encoded(&registry),
            "# HELP kinference_workers Workers.\n\
             # TYPE kinference_workers gauge\n\
             kinference_workers 3\n"
        );
    }
}

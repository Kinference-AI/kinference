//! Data-plane metric schema.
//!
//! `status` and `reason` live on the request counter only, so the
//! histogram has one series. `reason` is a closed enum. Raw request
//! attributes (path, host, client address) are never labels.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use prometheus_client::encoding::{EncodeLabelSet, EncodeLabelValue, LabelValueEncoder};
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::histogram::Histogram;
use prometheus_client::registry::{Registry, Unit};

/// Request-duration buckets, in seconds. Deliberately coarse: each
/// bucket is a full time series per label combination.
const DURATION_BUCKETS: [f64; 7] = [0.005, 0.025, 0.1, 0.5, 1.0, 5.0, 10.0];

/// Handles to every data-plane metric family. Cheap to clone via
/// `Arc`; construction does not require a registry so tests and
/// registry-less callers can record into detached families.
#[derive(Debug)]
pub struct Metrics {
    requests: Family<RequestLabels, Counter>,
    duration: Histogram,
}

impl Metrics {
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            requests: Family::default(),
            duration: Histogram::new(DURATION_BUCKETS.iter().copied()),
        })
    }

    /// Register the families. The registry's prefix supplies the
    /// `gateway_` namespace; the library appends `_total` and unit
    /// suffixes.
    pub fn register(&self, registry: &mut Registry) {
        registry.register(
            "requests",
            "HTTP requests served, by response status and reason",
            self.requests.clone(),
        );
        registry.register_with_unit(
            "request_duration",
            "End-to-end request duration",
            Unit::Seconds,
            self.duration.clone(),
        );
    }

    /// Record one completed request. Called by the proxy; public so
    /// out-of-crate tests can seed families.
    pub fn record_request(&self, status: u16, reason: Reason, elapsed: Duration) {
        self.requests
            .get_or_create(&RequestLabels {
                status: u32::from(status),
                reason,
            })
            .inc();
        self.duration.observe(elapsed.as_secs_f64());
    }
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct RequestLabels {
    status: u32,
    reason: Reason,
}

/// Why a request ended the way it did — disambiguates what a status
/// code alone conflates (a 503 from "route has no backend" vs "no
/// healthy endpoint"). Closed set: only failure variants fan out
/// into extra series, and only when they occur. `Draining` is
/// reserved for a response-producing drain path; today draining
/// closes connections instead.
#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub enum Reason {
    Ok,
    NoRoute,
    NoBackend,
    BackendUnresolved,
    /// The backend names a credential the gateway cannot produce, so
    /// the request was not forwarded. Distinct from
    /// [`Reason::BackendUnresolved`]: the backend itself resolved.
    CredentialUnresolved,
    TokenUnavailable,
    NoEndpoint,
    DialFailure,
    #[allow(dead_code)]
    Draining,
    Internal,
    /// The request body exceeded the gate's size cap.
    BodyTooLarge,
    /// The client stalled past the gate's idle bound mid-body.
    BodyTimeout,
}

impl Reason {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Reason::Ok => "ok",
            Reason::NoRoute => "no_route",
            Reason::NoBackend => "no_backend",
            Reason::BackendUnresolved => "backend_unresolved",
            Reason::CredentialUnresolved => "credential_unresolved",
            Reason::TokenUnavailable => "token_unavailable",
            Reason::NoEndpoint => "no_endpoint",
            Reason::DialFailure => "dial_failure",
            Reason::Draining => "draining",
            Reason::Internal => "internal",
            Reason::BodyTooLarge => "body_too_large",
            Reason::BodyTimeout => "body_timeout",
        }
    }
}

impl EncodeLabelValue for Reason {
    fn encode(&self, encoder: &mut LabelValueEncoder<'_>) -> Result<(), fmt::Error> {
        EncodeLabelValue::encode(&self.as_str(), encoder)
    }
}

#[cfg(test)]
mod tests {
    use prometheus_client::encoding::text::encode;

    use super::*;

    fn render(metrics: &Metrics) -> String {
        let mut registry = Registry::with_prefix("gateway");
        metrics.register(&mut registry);
        let mut out = String::new();
        encode(&mut out, &registry).expect("encode");
        out
    }

    #[test]
    fn recorded_request_renders_counter_and_histogram() {
        let metrics = Metrics::new();
        metrics.record_request(200, Reason::Ok, Duration::from_millis(30));
        metrics.record_request(200, Reason::Ok, Duration::from_millis(700));
        metrics.record_request(404, Reason::NoRoute, Duration::from_millis(1));

        let out = render(&metrics);
        assert!(
            out.contains("gateway_requests_total{status=\"200\",reason=\"ok\"} 2"),
            "{out}"
        );
        assert!(
            out.contains("gateway_requests_total{status=\"404\",reason=\"no_route\"} 1"),
            "{out}"
        );
        assert!(
            out.contains("gateway_request_duration_seconds_count 3"),
            "{out}"
        );
    }
}

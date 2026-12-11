//! Admin HTTP server: the readiness endpoint kubelet probes hit and
//! the Prometheus scrape endpoint.
//!
//! `GET /healthz/ready` answers 200 once the data plane has applied
//! its config bootstrap (file config loaded, or the first
//! `sync_complete` batch from the control plane) and 503 before
//! that. A control-plane reconnect never flips it back, because the
//! store keeps serving its last state while the stream resyncs; the
//! one thing that does is shutdown, so a draining pod leaves the
//! Service endpoints while in-flight work finishes.
//!
//! `GET /metrics` renders the registry in `OpenMetrics` text, followed by
//! the fleet's gauges.

use std::convert::Infallible;
use std::error::Error as StdError;
use std::pin::pin;
use std::sync::Arc;

use gateway_runtime::drain;
use gateway_state::FleetView;
use http_body_util::Full;
use hyper::body::Bytes;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Response, StatusCode};
use hyper_util::rt::TokioIo;
use kinference_fleet_state::gauges::FleetGauges;
use prometheus::Encoder;
use prometheus_client::registry::Registry;
use tokio::net::TcpListener;
use tokio::sync::watch;

const OPENMETRICS_CONTENT_TYPE: &str = "application/openmetrics-text; version=1.0.0; charset=utf-8";
/// The last line of an `OpenMetrics` body.
const EOF: &str = "# EOF\n";

/// The fleet's gauges, in the `prometheus` registry that the Kinference
/// crates of this process record into.
///
/// The registry may hold only gauges. A gauge has the same lines in the
/// Prometheus text format and in `OpenMetrics`, and a counter does not.
#[derive(Clone)]
pub struct FleetMetrics {
    registry: prometheus::Registry,
    gauges: FleetGauges,
}

impl FleetMetrics {
    pub fn new(fleet: &FleetView) -> Self {
        let registry = prometheus::Registry::new();
        let gauges = FleetGauges::new(
            fleet.handles.pools.clone(),
            fleet.handles.scrape.clone(),
            &registry,
        );
        Self { registry, gauges }
    }

    /// The families in the Prometheus text format.
    async fn encode(&self) -> Result<String, prometheus::Error> {
        self.gauges.refresh_index().await;
        let mut out = Vec::new();
        prometheus::TextEncoder::new().encode(&self.registry.gather(), &mut out)?;
        Ok(String::from_utf8_lossy(&out).into_owned())
    }
}

/// Accept loop on an already-bound listener (binding stays in
/// `main` so a bad `--admin-addr` fails startup instead of leaving
/// a silently unready pod). Runs until `drain` fires; in-flight
/// probe responses finish under the drain barrier like any other
/// connection.
pub async fn serve(
    listener: TcpListener,
    ready: watch::Receiver<bool>,
    registry: Arc<Registry>,
    fleet: FleetMetrics,
    drain: drain::Watch,
) {
    let mut stop = pin!(drain.clone().signaled());
    loop {
        tokio::select! {
            biased;
            _release = &mut stop => return,
            accepted = listener.accept() => {
                let (stream, _) = match accepted {
                    Ok(a) => a,
                    Err(e) => {
                        tracing::warn!(error = %e, "admin accept failed");
                        continue;
                    }
                };
                let ready = ready.clone();
                let registry = Arc::clone(&registry);
                let fleet = fleet.clone();
                let drain = drain.clone();
                tokio::spawn(async move {
                    let service = service_fn(move |req| {
                        let ready = *ready.borrow();
                        let registry = Arc::clone(&registry);
                        let fleet = fleet.clone();
                        async move {
                            let response =
                                respond(req.method(), req.uri().path(), ready, &registry, &fleet)
                                    .await;
                            Ok::<_, Infallible>(response)
                        }
                    });
                    let conn = http1::Builder::new()
                        .serve_connection(TokioIo::new(stream), service);
                    let mut conn = pin!(conn);
                    let result = tokio::select! {
                        res = conn.as_mut() => res,
                        shutdown = drain.signaled() => {
                            conn.as_mut().graceful_shutdown();
                            let res = conn.await;
                            drop(shutdown);
                            res
                        }
                    };
                    if let Err(e) = result {
                        tracing::debug!(error = %e, "admin connection error");
                    }
                });
            }
        }
    }
}

async fn respond(
    method: &Method,
    path: &str,
    ready: bool,
    registry: &Registry,
    fleet: &FleetMetrics,
) -> Response<Full<Bytes>> {
    if *method != Method::GET && *method != Method::HEAD {
        return static_response(StatusCode::NOT_FOUND, "not found\n");
    }
    match path {
        "/healthz/ready" => {
            if ready {
                static_response(StatusCode::OK, "ready\n")
            } else {
                static_response(StatusCode::SERVICE_UNAVAILABLE, "not ready\n")
            }
        }
        "/metrics" => match metrics_body(registry, fleet).await {
            Ok(out) => Response::builder()
                .status(StatusCode::OK)
                .header(hyper::header::CONTENT_TYPE, OPENMETRICS_CONTENT_TYPE)
                .body(Full::new(Bytes::from(out)))
                .expect("encoded metrics response is well-formed"),
            Err(e) => {
                tracing::warn!(error = &*e as &dyn StdError, "metrics encoding failed");
                static_response(StatusCode::INTERNAL_SERVER_ERROR, "encoding failed\n")
            }
        },
        _ => static_response(StatusCode::NOT_FOUND, "not found\n"),
    }
}

/// The registry's families, then the fleet's families, then one `# EOF`
/// line.
async fn metrics_body(
    registry: &Registry,
    fleet: &FleetMetrics,
) -> Result<String, Box<dyn StdError + Send + Sync>> {
    let mut out = String::new();
    prometheus_client::encoding::text::encode(&mut out, registry)?;
    let fleet = fleet.encode().await?;
    if out.ends_with(EOF) {
        out.truncate(out.len() - EOF.len());
    }
    out.push_str(&fleet);
    out.push_str(EOF);
    Ok(out)
}

fn static_response(status: StatusCode, body: &'static str) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .body(Full::new(Bytes::from_static(body.as_bytes())))
        .expect("static response parts are valid")
}

#[cfg(test)]
mod tests {
    use super::*;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    async fn spawn_admin(ready: watch::Receiver<bool>) -> (std::net::SocketAddr, drain::Signal) {
        spawn_admin_with(ready, Arc::new(Registry::default())).await
    }

    async fn spawn_admin_with(
        ready: watch::Receiver<bool>,
        registry: Arc<Registry>,
    ) -> (std::net::SocketAddr, drain::Signal) {
        spawn_admin_over(ready, registry, &gateway_state::Store::new()).await
    }

    async fn spawn_admin_over(
        ready: watch::Receiver<bool>,
        registry: Arc<Registry>,
        store: &gateway_state::Store,
    ) -> (std::net::SocketAddr, drain::Signal) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (signal, watch) = drain::channel();
        tokio::spawn(serve(
            listener,
            ready,
            registry,
            FleetMetrics::new(store.fleet()),
            watch,
        ));
        (addr, signal)
    }

    async fn get(addr: std::net::SocketAddr, path: &str) -> String {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        let request = format!("GET {path} HTTP/1.1\r\nhost: test\r\nconnection: close\r\n\r\n");
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        response
    }

    #[tokio::test]
    async fn not_ready_then_ready() {
        let (tx, rx) = watch::channel(false);
        let (addr, _stop) = spawn_admin(rx).await;

        let response = get(addr, "/healthz/ready").await;
        assert!(response.starts_with("HTTP/1.1 503"), "{response}");

        tx.send_replace(true);
        let response = get(addr, "/healthz/ready").await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    }

    #[tokio::test]
    async fn unknown_path_is_404() {
        let (_tx, rx) = watch::channel(true);
        let (addr, _stop) = spawn_admin(rx).await;

        let response = get(addr, "/nope").await;
        assert!(response.starts_with("HTTP/1.1 404"), "{response}");
    }

    #[tokio::test]
    async fn metrics_renders_recorded_series() {
        let metrics = gateway_runtime::Metrics::new();
        let mut registry = Registry::with_prefix("gateway");
        metrics.register(&mut registry);
        metrics.record_request(
            "b1",
            Some("web"),
            Some("route-a"),
            200,
            gateway_runtime::metrics::Reason::Ok,
            std::time::Duration::from_millis(5),
        );
        let (_tx, rx) = watch::channel(true);
        let (addr, _stop) = spawn_admin_with(rx, Arc::new(registry)).await;

        let response = get(addr, "/metrics").await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
        assert!(
            response.contains("application/openmetrics-text"),
            "{response}"
        );
        assert!(response.contains("gateway_requests_total"), "{response}");
        assert!(
            response.contains("gateway_request_duration_seconds"),
            "{response}"
        );
        // OpenMetrics bodies are EOF-terminated.
        assert!(response.trim_end().ends_with("# EOF"), "{response}");
        assert_eq!(response.matches("# EOF").count(), 1, "{response}");
        // The fleet's gauges follow the gateway's families.
        assert!(
            response.contains("# TYPE kinference_workers gauge"),
            "{response}"
        );
    }

    /// The sum of `kinference_workers` over its `state` label.
    fn workers(body: &str) -> u64 {
        body.lines()
            .filter(|l| l.starts_with("kinference_workers{"))
            .map(|l| l.rsplit(' ').next().unwrap().parse::<u64>().unwrap())
            .sum()
    }

    /// `/metrics` counts the workers that the store holds.
    #[tokio::test]
    async fn metrics_count_the_workers_of_the_store() {
        use gateway_state::{Worker, WorkerSet};
        use kinference_fleet_state::pool::test_spec;
        use kinference_fleet_state::workers::WorkerEntry;

        let store = gateway_state::Store::new();
        let spec = test_spec("a");
        let key = spec.key.clone();
        store.upsert_worker_set(WorkerSet {
            spec,
            labels: Default::default(),
            aliases: Vec::new(),
            service_name: "a".into(),
            kv_events_declared: false,
        });
        for id in [1, 2] {
            store.upsert_worker(Worker {
                id,
                worker_set: key.clone(),
                entry: WorkerEntry {
                    worker_id_str: format!("prod/pod-{id}"),
                    score_addr: format!("10.0.0.{id}:8000"),
                    model_name_hint: None,
                    current_models: Vec::new(),
                    http_url: None,
                    indexed_group: None,
                    initial_sync_complete: true,
                    kv_events_observed: false,
                    engine: None,
                    pod_name: None,
                    namespace: None,
                    node_name: None,
                    node_ip: None,
                    pod_ip: None,
                    availability_zone: None,
                    instance_type: None,
                },
                models: Vec::new(),
            });
        }
        let (_tx, rx) = watch::channel(true);
        let (addr, _stop) = spawn_admin_over(rx, Arc::new(Registry::default()), &store).await;

        assert_eq!(workers(&get(addr, "/metrics").await), 2);

        store.remove_worker(1);
        let response = get(addr, "/metrics").await;
        assert_eq!(workers(&response), 1, "{response}");
        assert_eq!(response.matches("# EOF").count(), 1, "{response}");
    }
}

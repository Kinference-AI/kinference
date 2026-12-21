//! Integration tests of the pick in this process. A route with a pool
//! reference, the fleet state of the store and a fake upstream stand in
//! for the control plane and the workers.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use gateway_config::backend::{ApiKeyAuth, BackendAuth};
use gateway_config::bind::{Bind, BindProtocol};
use gateway_config::config::GatewayConfig;
use gateway_config::extension::{ConfigValue, FailureMode, Limits};
use gateway_config::filter::HttpFilter;
use gateway_config::listener::{HttpListener, Listener};
use gateway_config::route::{HttpMatch, HttpRoute, InferencePoolRef, PathMatch};
use gateway_config::secret::{OpaqueSecret, SecretRef, SecretValue};
use gateway_runtime::extension::{Declarations, Extension, ExtensionBuilder, Registry};
use gateway_runtime::{Gateway, PickRuntime, PickSettings, TenantLabels, drain};
use gateway_state::{
    Destination, InferencePool, InferencePoolKey, ProviderDial, Store, Worker, WorkerSet,
};
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::client::legacy::Client;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use kinference_fleet_state::pool::test_spec;
use kinference_fleet_state::samples::ModelEntry;
use kinference_fleet_state::workers::WorkerEntry;
use kinference_policy::PoolKey;
use kinference_policy::compile::CompiledPolicy;
use kinference_policy::crd::{ApiFormat, InferencePolicySpec, ModelAlias, ProviderModel};
use kinference_policy::resolve::ResolvedProvider;
use prometheus::Encoder;
use tokio::net::{TcpListener, TcpStream};

const NS: &str = "infra";
const SET: &str = "llama-workers";
/// What the worker reports, and what the pick writes into the body.
const SERVED: &str = "acme/llama";
/// What the client asks for.
const ALIAS: &str = "llama";
const PROVIDER_MODEL: &str = "vendor/big";
const PROVIDER_ALIAS: &str = "big";
const PROVIDER_PATH: &str = "/serving/chat";
const CHAT: &str = "/v1/chat/completions";

const PICKED_ONCE: &str = "kinference_picks_total{api=\"chat_completions\",outcome=\"ok\"} 1";
const ABORTED_ONCE: &str = "kinference_body_aborted_total{reason=\"not_dispatched\"} 1";

/// How the fake upstream answers a chat completion.
#[derive(Clone, Copy)]
enum Upstream {
    Answer,
    /// Accepts the request and never sends a response head.
    Hang,
}

type Seen = Arc<Mutex<Vec<(String, Bytes, Option<String>)>>>;

/// A fake worker. It records the path, the body and the `authorization`
/// header of each request that is not a render call.
async fn spawn_upstream(mode: Upstream) -> (u16, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen = Seen::default();
    let record = Arc::clone(&seen);
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let record = Arc::clone(&record);
            tokio::spawn(async move {
                let svc = service_fn(move |req: Request<Incoming>| {
                    let record = Arc::clone(&record);
                    async move {
                        let path = req.uri().path().to_owned();
                        let authorization = req
                            .headers()
                            .get(http::header::AUTHORIZATION)
                            .map(|v| v.to_str().unwrap().to_owned());
                        let body = req.into_body().collect().await.unwrap().to_bytes();
                        if path.ends_with("/render") {
                            return Ok::<_, Infallible>(status(StatusCode::NOT_FOUND));
                        }
                        record.lock().unwrap().push((path, body, authorization));
                        if matches!(mode, Upstream::Hang) {
                            std::future::pending::<()>().await;
                        }
                        let answer = format!(
                            r#"{{"model":"{SERVED}","usage":{{"prompt_tokens":3,"completion_tokens":2}}}}"#
                        );
                        Ok(Response::new(Full::new(Bytes::from(answer))))
                    }
                });
                let _ = auto::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });
    (port, seen)
}

fn status(code: StatusCode) -> Response<Full<Bytes>> {
    let mut resp = Response::new(Full::new(Bytes::new()));
    *resp.status_mut() = code;
    resp
}

async fn free_port() -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    l.local_addr().unwrap().port()
}

fn set_key() -> PoolKey {
    PoolKey::namespaced(NS, SET)
}

fn settings() -> PickSettings {
    PickSettings {
        tokenizer_mount_dir: None,
        tokenizer_warmup: false,
        render_pool_max_idle_per_host: None,
        body_max_request_bytes: 1024,
        body_max_total_bytes: 1 << 20,
        tenant_labels: TenantLabels::None,
        observation_ttl: Duration::from_secs(600),
    }
}

fn worker_set() -> WorkerSet {
    let mut spec = test_spec(SET);
    spec.key = set_key();
    WorkerSet {
        spec,
        labels: BTreeMap::new(),
        aliases: vec![ModelAlias {
            name: Some(SERVED.into()),
            aliases: vec![ALIAS.into()],
        }],
        service_name: format!("{SET}-svc"),
        kv_events_declared: false,
    }
}

fn worker(port: u16) -> Worker {
    Worker {
        id: 1,
        worker_set: set_key(),
        entry: WorkerEntry {
            worker_id_str: format!("{NS}/w-1"),
            model_name_hint: None,
            current_models: vec![SERVED.into()],
            http_url: Some(format!("http://127.0.0.1:{port}/")),
            indexed_group: None,
            initial_sync_complete: true,
            kv_events_observed: false,
            score_addr: format!("127.0.0.1:{port}"),
            engine: None,
            pod_name: None,
            namespace: None,
            node_name: None,
            node_ip: None,
            pod_ip: None,
            availability_zone: None,
            instance_type: None,
        },
        models: vec![ModelEntry {
            name: SERVED.into(),
            max_model_len: Some(4096),
        }],
    }
}

fn provider() -> ResolvedProvider {
    ResolvedProvider {
        name: "vendor".into(),
        namespace: NS.into(),
        uid: None,
        labels: BTreeMap::new(),
        backend_key: format!("{NS}/vendor-be"),
        backend: None,
        api: ApiFormat::OpenAI,
        path: Some(PROVIDER_PATH.into()),
        models: vec![ProviderModel {
            name: Some(PROVIDER_MODEL.into()),
            aliases: vec![PROVIDER_ALIAS.into()],
            context_window: None,
        }],
    }
}

/// A policy whose one rule prefers a worker and falls back to the provider.
fn any_destination() -> CompiledPolicy {
    let spec: InferencePolicySpec = serde_json::from_str(
        r#"{"rules":[{"name":"any","route":{"select":[
            {"type":"Local","minimize":"PredictedTTFT"},
            {"type":"Provider","order":["vendor"]}]}}]}"#,
    )
    .unwrap();
    CompiledPolicy::compile("any", &spec)
}

fn provider_dial(port: u16) -> ProviderDial {
    ProviderDial {
        host: "localhost".into(),
        port,
        path_prefix: None,
        tls: None,
        auth: None,
    }
}

fn pool(dial: ProviderDial) -> InferencePool {
    InferencePool {
        key: InferencePoolKey::new(NS, "pool"),
        resource_version: "7".into(),
        policy: Arc::new(any_destination()),
        policy_source: None,
        destinations: vec![
            Destination::WorkerSet(set_key()),
            Destination::Provider {
                provider: provider(),
                dial,
            },
        ],
    }
}

/// One route with a pool reference, and no backend.
fn config(bind_port: u16) -> GatewayConfig {
    GatewayConfig {
        name: "test".into(),
        binds: vec![Bind {
            name: "b".into(),
            address: IpAddr::V4(Ipv4Addr::LOCALHOST),
            port: bind_port,
            bind_protocol: BindProtocol::Http,
            listeners: vec![Listener::Http(HttpListener {
                name: "l".into(),
                hostname: None,
                routes: vec![HttpRoute {
                    name: "r".into(),
                    matches: vec![HttpMatch {
                        host: None,
                        path: PathMatch::PathPrefix { value: "/".into() },
                        method: None,
                        headers: vec![],
                        query_params: vec![],
                    }],
                    backend_refs: vec![],
                    filters: vec![],
                    inference_pool: Some(InferencePoolRef {
                        namespace: NS.into(),
                        name: "pool".into(),
                    }),
                }],
            })],
        }],
        backends: vec![],
        secrets: vec![],
        extensions: vec![],
    }
}

struct Harness {
    bind_port: u16,
    store: Store,
    registry: prometheus::Registry,
    worker_seen: Seen,
    provider_seen: Seen,
    worker_port: u16,
    provider_port: u16,
    _stop: drain::Signal,
}

impl Harness {
    /// A gateway with the fleet state in its store and a started router.
    async fn start(worker: Upstream, settings: PickSettings) -> Self {
        Self::build(worker, |_| {}, Registry::new(), Some(settings)).await
    }

    /// `None` builds a gateway without picks.
    async fn build(
        worker_mode: Upstream,
        edit: impl FnOnce(&mut GatewayConfig),
        classes: Registry,
        settings: Option<PickSettings>,
    ) -> Self {
        let (worker_port, worker_seen) = spawn_upstream(worker_mode).await;
        let (provider_port, provider_seen) = spawn_upstream(Upstream::Answer).await;
        let bind_port = free_port().await;
        let mut cfg = config(bind_port);
        edit(&mut cfg);

        let store = Store::new();
        let _ = store.apply(&cfg);
        store.upsert_worker_set(worker_set());
        store.upsert_worker(self::worker(worker_port));
        store.upsert_inference_pool(pool(provider_dial(provider_port)));

        let registry = prometheus::Registry::new();
        let (stop, watch) = drain::channel();
        let mut gw = Gateway::new(store.clone()).with_classes(classes);
        if let Some(settings) = settings {
            gw = gw
                .with_picks(PickRuntime {
                    registry: registry.clone(),
                    hub_token: None,
                    settings,
                })
                .expect("the router starts");
        }
        tokio::spawn(async move { gw.run(watch).await.unwrap() });
        for _ in 0..80 {
            if TcpStream::connect(("127.0.0.1", bind_port)).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        Self {
            bind_port,
            store,
            registry,
            worker_seen,
            provider_seen,
            worker_port,
            provider_port,
            _stop: stop,
        }
    }

    fn exposition(&self) -> String {
        let mut out = Vec::new();
        prometheus::TextEncoder::new()
            .encode(&self.registry.gather(), &mut out)
            .unwrap();
        String::from_utf8(out).unwrap()
    }

    async fn wait_for(&self, line: &str) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !self.exposition().contains(line) {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("`{line}` never showed in:\n{}", self.exposition()));
    }

    async fn post(&self, body: impl Into<Bytes>) -> (StatusCode, Bytes) {
        let client: Client<_, Full<Bytes>> = Client::builder(TokioExecutor::new()).build_http();
        let req = Request::post(format!("http://127.0.0.1:{}{CHAT}", self.bind_port))
            .header("content-type", "application/json")
            .body(Full::new(body.into()))
            .unwrap();
        let resp = client.request(req).await.expect("request failed");
        let status = resp.status();
        (status, resp.into_body().collect().await.unwrap().to_bytes())
    }

    /// The picks that the worker's endpoint counts as in flight.
    fn in_flight(&self) -> u32 {
        self.in_flight_at(self.worker_port)
    }

    fn in_flight_at(&self, port: u16) -> u32 {
        let pools = self.store.fleet().handles.pools.snapshot();
        let pool = pools.iter().find(|p| p.key == set_key()).unwrap();
        pool.inflight.get(&format!("127.0.0.1:{port}"))
    }
}

fn chat(model: &str) -> String {
    format!(r#"{{"model":"{model}","messages":[{{"role":"user","content":"hi"}}]}}"#)
}

fn model_of(body: &[u8]) -> String {
    let json: serde_json::Value = serde_json::from_slice(body).unwrap();
    json["model"].as_str().unwrap().to_owned()
}

/// The worker receives the body with the model that the pick resolved, and
/// the pick counts in the registry.
#[tokio::test]
async fn a_pool_route_sends_the_picked_body_to_the_worker() {
    let h = Harness::start(Upstream::Answer, settings()).await;

    let (status, _) = h.post(chat(ALIAS)).await;
    assert_eq!(status, StatusCode::OK);

    let seen = h.worker_seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].0, CHAT);
    assert_eq!(model_of(&seen[0].1), SERVED);
    assert!(h.provider_seen.lock().unwrap().is_empty());
    h.wait_for(PICKED_ONCE).await;
    assert_eq!(h.in_flight(), 0);
}

/// A provider pick reaches the provider on the provider's path, with the
/// provider's name for the model.
#[tokio::test]
async fn a_provider_pick_dispatches_on_the_providers_path() {
    let h = Harness::start(Upstream::Answer, settings()).await;

    let (status, _) = h.post(chat(PROVIDER_ALIAS)).await;
    assert_eq!(status, StatusCode::OK);

    let seen = h.provider_seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].0, PROVIDER_PATH);
    assert_eq!(model_of(&seen[0].1), PROVIDER_MODEL);
    assert_eq!(seen[0].2, None);
    assert!(h.worker_seen.lock().unwrap().is_empty());
}

/// A provider pick dials from the dial settings of the pool's destination:
/// the path prefix goes ahead of the provider's path, and the credential
/// comes from the provider's Secret.
#[tokio::test]
async fn a_provider_pick_sends_the_providers_prefix_and_credential() {
    let h = Harness::start(Upstream::Answer, settings()).await;
    h.store.upsert_secret(
        OpaqueSecret::new(
            NS,
            "vendor-key",
            BTreeMap::from([("token".to_string(), SecretValue::new("sk-1"))]),
        )
        .into(),
    );
    h.store.upsert_inference_pool(pool(ProviderDial {
        path_prefix: Some("/edge".into()),
        auth: Some(BackendAuth::ApiKey(ApiKeyAuth {
            secret_ref: SecretRef::new(NS, "vendor-key", "token"),
            header: http::header::AUTHORIZATION,
            prefix: "Bearer ".into(),
        })),
        ..provider_dial(h.provider_port)
    }));

    let (status, _) = h.post(chat(PROVIDER_ALIAS)).await;
    assert_eq!(status, StatusCode::OK);

    let seen = h.provider_seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].0, format!("/edge{PROVIDER_PATH}"));
    assert_eq!(seen[0].2.as_deref(), Some("Bearer sk-1"));
}

/// A body over `body_max_request_bytes` gets a 413.
#[tokio::test]
async fn a_body_over_the_request_limit_gets_a_413() {
    let h = Harness::start(Upstream::Answer, settings()).await;

    let (status, _) = h.post(vec![b'x'; 2048]).await;
    assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
    assert!(h.worker_seen.lock().unwrap().is_empty());
}

/// A model that no ready worker and no provider serves gets a 503.
#[tokio::test]
async fn a_model_without_a_ready_worker_gets_a_503() {
    let h = Harness::start(Upstream::Answer, settings()).await;

    let (status, body) = h.post(chat("nobody-serves-this")).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(String::from_utf8_lossy(&body).contains("nobody-serves-this"));
}

/// On a gateway without picks, a route with a pool reference answers 503
/// and does not fall back to its backends.
#[tokio::test]
async fn a_pool_route_gets_a_503_without_picks() {
    let h = Harness::build(Upstream::Answer, |_| {}, Registry::new(), None).await;

    let (status, _) = h.post(chat(ALIAS)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(h.worker_seen.lock().unwrap().is_empty());
}

/// A route whose pool the store does not hold answers 500.
#[tokio::test]
async fn a_route_with_an_unresolved_pool_gets_a_500() {
    let h = Harness::start(Upstream::Answer, settings()).await;
    h.store
        .remove_inference_pool(&InferencePoolKey::new(NS, "pool"));

    let (status, _) = h.post(chat(ALIAS)).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(h.worker_seen.lock().unwrap().is_empty());
}

struct SelectsToo;

impl Extension for SelectsToo {}

impl ExtensionBuilder for SelectsToo {
    fn declares(&self) -> Declarations {
        Declarations {
            selects_targets: true,
            ..Default::default()
        }
    }

    fn build(&self) -> Box<dyn Extension> {
        Box::new(SelectsToo)
    }
}

/// A route with a pool reference and a selecting extension has two
/// selectors, and answers 500.
#[tokio::test]
async fn a_pool_route_with_a_selecting_extension_gets_a_500() {
    let mut classes = Registry::new();
    classes
        .register_builder("selects-too", Arc::new(SelectsToo))
        .unwrap();
    let with_selector = |cfg: &mut GatewayConfig| {
        cfg.extensions.push(gateway_config::extension::Extension {
            namespace: String::new(),
            name: "selects-too".into(),
            class: "selects-too".into(),
            failure_mode: FailureMode::default(),
            limits: Limits::default(),
            config: ConfigValue::Null,
        });
        let Listener::Http(listener) = &mut cfg.binds[0].listeners[0] else {
            unreachable!("the config has one HTTP listener");
        };
        listener.routes[0].filters.push(HttpFilter::ExtensionRef {
            name: "selects-too".into(),
            namespace: String::new(),
        });
    };
    let h = Harness::build(Upstream::Answer, with_selector, classes, Some(settings())).await;

    let (status, _) = h.post(chat(ALIAS)).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(h.worker_seen.lock().unwrap().is_empty());
}

/// A body that takes the buffered bodies over `body_max_total_bytes` gets
/// a 503, and its bytes do not stay counted.
#[tokio::test]
async fn a_body_over_the_total_gets_a_503_and_frees_its_bytes() {
    let fits = chat(ALIAS);
    let h = Harness::start(
        Upstream::Answer,
        PickSettings {
            body_max_total_bytes: fits.len() as u64,
            ..settings()
        },
    )
    .await;

    let mut over = chat(ALIAS);
    over.push_str(&" ".repeat(200));
    for _ in 0..2 {
        let (status, _) = h.post(over.clone()).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    }
    assert!(h.worker_seen.lock().unwrap().is_empty());

    for _ in 0..2 {
        let (status, _) = h.post(fits.clone()).await;
        assert_eq!(status, StatusCode::OK);
    }
}

/// A pick whose dial fails ends with an abort, and leaves nothing in
/// flight.
#[tokio::test]
async fn a_failed_dial_aborts_the_pick() {
    let h = Harness::start(Upstream::Answer, settings()).await;
    // The worker that the fleet state names listens nowhere.
    let closed = free_port().await;
    h.store.upsert_worker(worker(closed));

    let (status, _) = h.post(chat(ALIAS)).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    h.wait_for(ABORTED_ONCE).await;
    assert_eq!(h.in_flight_at(closed), 0);
}

/// A client that leaves while the gateway waits for the worker's response
/// head aborts the pick.
#[tokio::test]
async fn a_client_that_leaves_during_the_dial_aborts_the_pick() {
    let h = Arc::new(Harness::start(Upstream::Hang, settings()).await);

    let client = tokio::spawn({
        let h = Arc::clone(&h);
        async move { h.post(chat(ALIAS)).await }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        while h.worker_seen.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the worker receives the request");
    assert_eq!(h.in_flight(), 1);

    client.abort();
    h.wait_for(ABORTED_ONCE).await;
    assert_eq!(h.in_flight(), 0);
}

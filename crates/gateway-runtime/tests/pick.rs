//! Integration tests of the pick in this process. The fleet state of the
//! store and a fake upstream stand in for the control plane and the
//! workers.

use std::collections::BTreeMap;
use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use gateway_runtime::{Metrics, PickSettings, TenantLabels, drain};
use gateway_state::backend::{ApiKeyAuth, BackendAuth};
use gateway_state::secret::{OpaqueSecret, SecretRef, SecretValue};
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
use kinference_policy::resolved::ResolvedProvider;
use kinference_policy::spec::{ApiFormat, InferencePolicySpec, ModelAlias, ProviderModel};
use prometheus::Encoder;
use tokio::net::TcpListener;

mod support;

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
    /// A gateway with the fleet state in its store.
    async fn start(worker_mode: Upstream, settings: PickSettings) -> Self {
        let (worker_port, worker_seen) = spawn_upstream(worker_mode).await;
        let (provider_port, provider_seen) = spawn_upstream(Upstream::Answer).await;

        let store = Store::new();
        store.upsert_worker_set(worker_set());
        store.upsert_worker(self::worker(worker_port));
        store.upsert_inference_pool(pool(provider_dial(provider_port)));

        let registry = prometheus::Registry::new();
        let serving = support::serve(&store, Metrics::new(), registry.clone(), settings).await;
        Self {
            bind_port: serving.port,
            store,
            registry,
            worker_seen,
            provider_seen,
            worker_port,
            provider_port,
            _stop: serving.stop,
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
        self.post_to(CHAT, body).await
    }

    async fn post_to(&self, path: &str, body: impl Into<Bytes>) -> (StatusCode, Bytes) {
        let client: Client<_, Full<Bytes>> = Client::builder(TokioExecutor::new()).build_http();
        let req = Request::post(format!("http://127.0.0.1:{}{path}", self.bind_port))
            .header("content-type", "application/json")
            .body(Full::new(body.into()))
            .unwrap();
        let resp = client.request(req).await.expect("request failed");
        let status = resp.status();
        (status, resp.into_body().collect().await.unwrap().to_bytes())
    }

    async fn get(&self, path: &str) -> (StatusCode, Bytes) {
        let client: Client<_, Full<Bytes>> = Client::builder(TokioExecutor::new()).build_http();
        let req = Request::get(format!("http://127.0.0.1:{}{path}", self.bind_port))
            .body(Full::new(Bytes::new()))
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

/// A body that both the chat completions API and the Messages API take.
fn messages(model: &str) -> String {
    format!(r#"{{"model":"{model}","max_tokens":8,"messages":[{{"role":"user","content":"hi"}}]}}"#)
}

fn model_of(body: &[u8]) -> String {
    let json: serde_json::Value = serde_json::from_slice(body).unwrap();
    json["model"].as_str().unwrap().to_owned()
}

/// The worker receives the body with the model that the pick resolved, and
/// the pick counts in the registry.
#[tokio::test]
async fn a_pick_sends_the_picked_body_to_the_worker() {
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

/// A request to each API path reaches the pick, which sends it to the
/// worker on the same path.
#[tokio::test]
async fn each_api_path_reaches_the_pick() {
    let h = Harness::start(Upstream::Answer, settings()).await;

    let paths = [CHAT, "/v1/messages", "/v1/messages/count_tokens"];
    for path in paths {
        let (status, _) = h.post_to(path, messages(ALIAS)).await;
        assert_eq!(status, StatusCode::OK, "{path}");
    }

    let seen: Vec<String> = h
        .worker_seen
        .lock()
        .unwrap()
        .iter()
        .map(|(path, _, _)| path.clone())
        .collect();
    assert_eq!(seen, paths);
}

/// A request to a path that is not an API path gets a 404, and no pick.
#[tokio::test]
async fn another_path_gets_a_404() {
    let h = Harness::start(Upstream::Answer, settings()).await;

    for path in ["/", "/v1/chat/completions/", "/prefix/v1/messages"] {
        let (status, _) = h.post_to(path, chat(ALIAS)).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{path}");
    }
    assert!(h.worker_seen.lock().unwrap().is_empty());
}

/// The model list at `GET /v1/models` names the served model and its
/// alias, with the context window, and no provider model.
#[tokio::test]
async fn the_model_list_names_the_served_model_and_its_alias() {
    let h = Harness::start(Upstream::Answer, settings()).await;

    let (status, body) = h.get("/v1/models").await;
    assert_eq!(status, StatusCode::OK);
    let list: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let ids: Vec<&str> = list["data"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, [SERVED, ALIAS]);
    assert_eq!(list["data"][0]["context_window"], 4096);
    assert_eq!(list["data"][0]["max_input_tokens"], 4096);
    assert_eq!(list["first_id"], SERVED);
    assert_eq!(list["last_id"], ALIAS);
    assert!(h.worker_seen.lock().unwrap().is_empty());
}

/// The model list answers an empty list while the store holds no fleet.
#[tokio::test]
async fn the_model_list_is_empty_until_the_fleet_arrives() {
    let h = Harness::start(Upstream::Answer, settings()).await;
    h.store.remove_worker(1);
    h.store.remove_worker_set(&set_key());

    let (status, body) = h.get("/v1/models").await;
    assert_eq!(status, StatusCode::OK);
    let list: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(list["data"], serde_json::json!([]));
    assert_eq!(list["first_id"], serde_json::Value::Null);
}

/// The model list takes only GET and HEAD; the gateway answers a 405
/// that names them, and no pick runs.
#[tokio::test]
async fn the_model_list_rejects_the_other_methods() {
    let h = Harness::start(Upstream::Answer, settings()).await;

    let client: Client<_, Full<Bytes>> = Client::builder(TokioExecutor::new()).build_http();
    let req = Request::post(format!("http://127.0.0.1:{}/v1/models", h.bind_port))
        .body(Full::new(Bytes::new()))
        .unwrap();
    let resp = client.request(req).await.expect("request failed");
    assert_eq!(resp.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_eq!(
        resp.headers().get(http::header::ALLOW).unwrap(),
        "GET, HEAD"
    );
    assert!(h.worker_seen.lock().unwrap().is_empty());
}

/// An API path gets a 503 while the store holds no pool, and serves once
/// the pool arrives.
#[tokio::test]
async fn an_api_path_gets_a_503_until_the_pool_arrives() {
    let h = Harness::start(Upstream::Answer, settings()).await;
    h.store
        .remove_inference_pool(&InferencePoolKey::new(NS, "pool"));

    let (status, _) = h.post(chat(ALIAS)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(h.worker_seen.lock().unwrap().is_empty());

    h.store
        .upsert_inference_pool(pool(provider_dial(h.provider_port)));
    let (status, _) = h.post(chat(ALIAS)).await;
    assert_eq!(status, StatusCode::OK);
}

/// A pool without a destination gets the pick's answer: a 403 for a
/// model that a worker reports, and a 503 for a model that only an alias
/// of a destination would resolve.
#[tokio::test]
async fn a_pool_without_a_destination_gets_the_picks_answer() {
    let h = Harness::start(Upstream::Answer, settings()).await;
    h.store.upsert_inference_pool(InferencePool {
        destinations: vec![],
        ..pool(provider_dial(h.provider_port))
    });

    let (status, _) = h.post(chat(SERVED)).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = h.post(chat(ALIAS)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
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

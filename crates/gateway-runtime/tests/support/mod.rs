//! A gateway that serves one pool of providers. A test names a provider
//! as the model of a chat completion, and the pick sends the request to
//! that provider's dial settings.

// Each test binary uses a part of this module.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use gateway_config::bind::{Bind, BindProtocol};
use gateway_config::listener::{HttpListener, Listener};
use gateway_config::route::{HttpMatch, HttpRoute, InferencePoolRef, PathMatch};
use gateway_runtime::{Gateway, Metrics, PickRuntime, PickSettings, TenantLabels, drain};
use gateway_state::{Destination, InferencePool, InferencePoolKey, ProviderDial, Store};
use http::Request;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use kinference_policy::compile::CompiledPolicy;
use kinference_policy::crd::{ApiFormat, InferencePolicySpec, ProviderModel};
use kinference_policy::resolve::ResolvedProvider;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

pub const NS: &str = "infra";
pub const POOL: &str = "pool";
pub const CHAT: &str = "/v1/chat/completions";

/// One provider of the pool. A request for the model `name` goes to it.
pub struct Provider {
    pub name: String,
    pub dial: ProviderDial,
    /// Replaces the path of the client's request.
    pub path: Option<String>,
}

impl Provider {
    pub fn new(name: &str, dial: ProviderDial) -> Self {
        Self {
            name: name.into(),
            dial,
            path: None,
        }
    }

    pub fn on_path(mut self, path: &str) -> Self {
        self.path = Some(path.into());
        self
    }
}

/// `host:port` in the clear, without a credential.
pub fn dial(host: &str, port: u16) -> ProviderDial {
    ProviderDial {
        host: host.into(),
        port,
        path_prefix: None,
        tls: None,
        auth: None,
    }
}

/// The pool `infra/pool`, whose policy sends a model to the provider of
/// the same name.
pub fn pool(providers: Vec<Provider>) -> InferencePool {
    let order: Vec<&str> = providers.iter().map(|p| p.name.as_str()).collect();
    let spec: InferencePolicySpec = serde_json::from_value(serde_json::json!({
        "rules": [{"name": "any", "route": {"select": [{"type": "Provider", "order": order}]}}]
    }))
    .unwrap();
    let policy = CompiledPolicy::compile("any", &spec);
    InferencePool {
        key: InferencePoolKey::new(NS, POOL),
        resource_version: "1".into(),
        policy: Arc::new(policy),
        policy_source: None,
        destinations: providers
            .into_iter()
            .map(|p| Destination::Provider {
                provider: ResolvedProvider {
                    name: p.name.clone(),
                    namespace: NS.into(),
                    uid: None,
                    labels: BTreeMap::new(),
                    backend: None,
                    api: ApiFormat::OpenAI,
                    path: p.path,
                    models: vec![ProviderModel {
                        name: Some(format!("{}-model", p.name)),
                        aliases: vec![p.name],
                        context_window: None,
                    }],
                },
                dial: p.dial,
            })
            .collect(),
    }
}

pub fn chat_body(model: &str) -> Bytes {
    Bytes::from(format!(
        r#"{{"model":"{model}","messages":[{{"role":"user","content":"hi"}}]}}"#
    ))
}

pub type TestClient = Client<HttpConnector, Full<Bytes>>;

pub fn client() -> TestClient {
    Client::builder(TokioExecutor::new()).build_http()
}

/// A cleartext bind on `port`.
pub fn bind(name: &str, port: u16) -> Bind {
    Bind {
        name: name.into(),
        address: IpAddr::V4(Ipv4Addr::LOCALHOST),
        port,
        bind_protocol: BindProtocol::Http,
        listeners: vec![Listener::Http(HttpListener {
            name: "l".into(),
            hostname: None,
            routes: vec![HttpRoute {
                name: "r".into(),
                matches: vec![HttpMatch {
                    host: None,
                    path: PathMatch::Exact { value: CHAT.into() },
                    method: None,
                    headers: vec![],
                    query_params: vec![],
                }],
                backend_refs: vec![],
                filters: vec![],
                inference_pool: Some(InferencePoolRef {
                    namespace: NS.into(),
                    name: POOL.into(),
                }),
            }],
        })],
    }
}

pub async fn free_port() -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    l.local_addr().unwrap().port()
}

pub async fn wait_for_listening(port: u16) {
    for _ in 0..100 {
        if TcpStream::connect(("127.0.0.1", port)).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the gateway never listened on {port}");
}

/// A gateway that listens on `port` until `stop` drains.
pub struct Serving {
    pub port: u16,
    pub stop: drain::Signal,
    pub task: JoinHandle<()>,
}

/// Starts a gateway over `store` on a free port.
pub async fn serve(
    store: &Store,
    metrics: Arc<Metrics>,
    registry: prometheus::Registry,
    settings: PickSettings,
) -> Serving {
    let port = free_port().await;
    store.upsert_bind(bind("b", port)).unwrap();

    let picks = PickRuntime {
        registry,
        hub_token: None,
        settings,
    };
    let gateway = Gateway::new(store.clone(), metrics, picks).expect("the router starts");
    let (stop, watch) = drain::channel();
    let task = tokio::spawn(async move { gateway.run(watch).await.unwrap() });
    wait_for_listening(port).await;
    Serving { port, stop, task }
}

pub fn pick_settings() -> PickSettings {
    PickSettings {
        tokenizer_mount_dir: None,
        tokenizer_warmup: false,
        render_pool_max_idle_per_host: None,
        body_max_request_bytes: 1 << 20,
        body_max_total_bytes: 1 << 24,
        tenant_labels: TenantLabels::None,
        observation_ttl: Duration::from_secs(600),
    }
}

pub struct TestGateway {
    pub port: u16,
    pub store: Store,
    pub metrics: Arc<Metrics>,
    pub stop: drain::Signal,
    pub task: JoinHandle<()>,
}

impl TestGateway {
    /// A gateway that serves the pool of `store` on a free port.
    pub async fn start(store: Store) -> Self {
        let metrics = Metrics::new();
        let registry = prometheus::Registry::new();
        let Serving { port, stop, task } =
            serve(&store, Arc::clone(&metrics), registry, pick_settings()).await;
        Self {
            port,
            store,
            metrics,
            stop,
            task,
        }
    }

    pub fn url(&self) -> String {
        format!("http://127.0.0.1:{}{CHAT}", self.port)
    }

    /// The head of a chat completion, which a test may add headers to.
    pub fn request(&self) -> http::request::Builder {
        Request::post(self.url()).header("content-type", "application/json")
    }

    /// Sends a chat completion for the provider `model`.
    pub async fn chat(&self, model: &str) -> http::Response<Incoming> {
        let req = self.request().body(Full::new(chat_body(model))).unwrap();
        client().request(req).await.expect("request failed")
    }

    /// The `gateway_` families that the gateway recorded, as text.
    pub fn scrape(&self) -> String {
        let mut registry = prometheus_client::registry::Registry::with_prefix("gateway");
        self.metrics.register(&mut registry);
        let mut out = String::new();
        prometheus_client::encoding::text::encode(&mut out, &registry).expect("encode");
        out
    }

    /// Drains the gateway and waits for its accept loop.
    pub async fn shutdown(self) {
        self.stop.drain().await;
        tokio::time::timeout(Duration::from_secs(2), self.task)
            .await
            .expect("the gateway did not shut down")
            .unwrap();
    }
}

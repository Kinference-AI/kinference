//! Provider credentials, end to end: a real `Gateway` in front of a
//! recording upstream that stands in for an external provider, so
//! what the provider receives is what is asserted rather than what
//! the config resolved to.
//!
//! The upstream is plaintext here. In production a credential belongs
//! on a TLS connection — the store warns when it isn't — but the
//! header the gateway attaches is the same either way, and TLS
//! origination has its own tests.

mod support;

use std::convert::Infallible;
use std::sync::Arc;
use std::sync::Mutex as StdMutex;

use bytes::Bytes;
use gateway_config::backend::{ApiKeyAuth, BackendAuth};
use gateway_config::secret::{OpaqueSecret, Secret, SecretRef, SecretValue};
use gateway_state::Store;
use http::{Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use support::{Provider, TestGateway};
use tokio::net::TcpListener;

// =================== test harness ===================

/// The headers of one request, lowercased names paired with values.
type RequestHeaders = Vec<(String, String)>;

/// Every request one upstream received, as the header values that
/// matter to these tests.
#[derive(Clone, Default)]
struct Received(Arc<StdMutex<Vec<RequestHeaders>>>);

impl Received {
    /// Every value seen for `name`, across every request, in arrival
    /// order — so "exactly one" is a claim about the wire and not
    /// about `HeaderMap::get`, which would hide a second value.
    fn values(&self, name: &str) -> Vec<String> {
        self.0
            .lock()
            .expect("upstream record")
            .iter()
            .flatten()
            .filter(|(k, _)| k == name)
            .map(|(_, v)| v.clone())
            .collect()
    }

    fn request_count(&self) -> usize {
        self.0.lock().expect("upstream record").len()
    }
}

/// An upstream that records the headers of every request it answers.
/// Non-UTF-8 values cannot reach it: they are not valid in a header.
async fn spawn_recording_upstream() -> (u16, Received) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let received = Received::default();
    let record = received.clone();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let record = record.clone();
            tokio::spawn(async move {
                let io = TokioIo::new(stream);
                let svc = service_fn(move |req: Request<Incoming>| {
                    let record = record.clone();
                    async move {
                        let headers = req
                            .headers()
                            .iter()
                            .map(|(k, v)| {
                                (
                                    k.as_str().to_owned(),
                                    String::from_utf8_lossy(v.as_bytes()).into_owned(),
                                )
                            })
                            .collect();
                        record.0.lock().expect("upstream record").push(headers);
                        Ok::<_, Infallible>(http::Response::new(Full::new(Bytes::from("ok"))))
                    }
                });
                let _ = auto::Builder::new(TokioExecutor::new())
                    .serve_connection(io, svc)
                    .await;
            });
        }
    });
    (port, received)
}

/// A credential secret under `name`, holding `value` at `apiKey`.
fn credential(name: &str, value: &str) -> Secret {
    OpaqueSecret::new(
        "",
        name,
        [("apiKey".to_string(), SecretValue::new(value))]
            .into_iter()
            .collect(),
    )
    .into()
}

/// The provider `provider`, authenticating with the `apiKey` of
/// `secret`. `header` and `prefix` are `None` for the defaults.
fn provider(port: u16, secret: &str, header: Option<&str>, prefix: Option<&str>) -> Provider {
    let mut dial = support::dial("localhost", port);
    dial.auth = Some(BackendAuth::ApiKey(ApiKeyAuth {
        secret_ref: SecretRef::new("", secret, "apiKey"),
        header: header.map_or(http::header::AUTHORIZATION, |h| {
            http::HeaderName::from_bytes(h.as_bytes()).expect("valid header name")
        }),
        prefix: prefix.unwrap_or("Bearer ").to_string(),
    }));
    Provider::new("provider", dial)
}

/// A gateway whose pool holds `provider`, with `secrets` in its store.
async fn gateway(provider: Provider, secrets: Vec<Secret>) -> TestGateway {
    let store = Store::new();
    for secret in secrets {
        store.upsert_secret(secret);
    }
    store.upsert_inference_pool(support::pool(vec![provider]));
    TestGateway::start(store).await
}

// =================== tests ===================

/// The invariant the whole feature rests on: the provider receives
/// exactly one credential header, the configured one, even though the
/// client sent one of its own under the same name.
#[tokio::test]
async fn provider_receives_exactly_one_credential() {
    let (upstream_port, received) = spawn_recording_upstream().await;
    let gw = gateway(
        provider(upstream_port, "provider-key", None, None),
        vec![credential("provider-key", "sk-test")],
    )
    .await;

    let req = gw
        .request()
        // The client's own credential, which must not reach the
        // provider and must not be sent beside the gateway's.
        .header("authorization", "Bearer client-token")
        .body(Full::new(support::chat_body("provider")))
        .unwrap();
    let resp = support::client()
        .request(req)
        .await
        .expect("request failed");
    assert_eq!(resp.status(), StatusCode::OK);

    assert_eq!(received.values("authorization"), vec!["Bearer sk-test"]);

    gw.shutdown().await;
}

/// A provider that names its own header and wants the key bare gets
/// exactly that, and nothing lands in `authorization`.
#[tokio::test]
async fn a_configured_header_and_empty_prefix_reach_the_provider() {
    let (upstream_port, received) = spawn_recording_upstream().await;
    let gw = gateway(
        provider(upstream_port, "provider-key", Some("x-api-key"), Some("")),
        vec![credential("provider-key", "sk-test")],
    )
    .await;

    let resp = gw.chat("provider").await;
    assert_eq!(resp.status(), StatusCode::OK);

    assert_eq!(received.values("x-api-key"), vec!["sk-test"]);
    assert!(
        received.values("authorization").is_empty(),
        "{:?}",
        received.values("authorization")
    );

    gw.shutdown().await;
}

/// A credential the gateway does not have fails the request instead
/// of reaching the provider without it: unauthenticated is not a
/// degraded version of authenticated, it is a different request.
#[tokio::test]
async fn an_unresolved_credential_fails_the_request_unsent() {
    let (upstream_port, received) = spawn_recording_upstream().await;
    // The provider names a secret; no secret is registered.
    let gw = gateway(provider(upstream_port, "provider-key", None, None), vec![]).await;

    let resp = gw.chat("provider").await;
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        received.request_count(),
        0,
        "the provider must not be dialed"
    );

    gw.shutdown().await;
}

/// The credential the secret carries at the time of the request, not
/// the one that was there when the provider was applied.
#[tokio::test]
async fn a_rotated_credential_is_what_the_next_request_carries() {
    let (upstream_port, received) = spawn_recording_upstream().await;
    let gw = gateway(
        provider(upstream_port, "provider-key", None, None),
        vec![credential("provider-key", "sk-old")],
    )
    .await;

    let resp = gw.chat("provider").await;
    assert_eq!(resp.status(), StatusCode::OK);
    resp.into_body().collect().await.expect("drain body");

    gw.store.upsert_secret(credential("provider-key", "sk-new"));

    let resp = gw.chat("provider").await;
    assert_eq!(resp.status(), StatusCode::OK);

    assert_eq!(
        received.values("authorization"),
        vec!["Bearer sk-old", "Bearer sk-new"]
    );

    gw.shutdown().await;
}

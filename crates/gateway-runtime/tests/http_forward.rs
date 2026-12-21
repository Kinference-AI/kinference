//! Forwarding tests. A hyper echo server stands in for a provider, and
//! a real `Gateway` forwards a chat completion to it over HTTP/1.1 and
//! HTTP/2 clients.

use std::convert::Infallible;

use bytes::Bytes;
use gateway_state::{ProviderDial, Store};
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::client::legacy::Client;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;
use tokio::net::TcpListener;

mod support;

use support::{CHAT, Provider, TestGateway, chat_body, dial, pool};

/// The provider that the tests name as the model.
const VENDOR: &str = "vendor";

/// An echo server. The response body is the request body. The response
/// headers report the request line, the authority, the framing headers,
/// and each `x-test-*` request header as `x-echo-*`.
async fn spawn_echo() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let svc = service_fn(|req: Request<Incoming>| async move {
                    let header = |name: http::HeaderName| {
                        req.headers()
                            .get(name)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_owned)
                    };
                    // The `Host` header on H1, the `:authority` that
                    // hyper folds into the URI on H2.
                    let host = header(http::header::HOST)
                        .or_else(|| req.uri().authority().map(ToString::to_string))
                        .unwrap_or_default();
                    let target = req
                        .uri()
                        .path_and_query()
                        .map(ToString::to_string)
                        .unwrap_or_default();
                    let mut builder = Response::builder()
                        .header("x-echo-request", format!("{} {target}", req.method()))
                        .header("x-echo-host", host)
                        .header(
                            "x-recv-content-length",
                            header(http::header::CONTENT_LENGTH).unwrap_or("none".into()),
                        )
                        .header(
                            "x-recv-transfer-encoding",
                            header(http::header::TRANSFER_ENCODING).unwrap_or("none".into()),
                        )
                        // Hop-by-hop on the way back to the client.
                        .header("connection", "x-upstream-hop")
                        .header("x-upstream-hop", "1");
                    for (name, value) in req.headers() {
                        if let Some(rest) = name.as_str().strip_prefix("x-test-") {
                            builder = builder.header(format!("x-echo-{rest}"), value);
                        }
                    }
                    let body = req.into_body().collect().await.unwrap().to_bytes();
                    Ok::<_, Infallible>(builder.body(Full::new(body)).unwrap())
                });
                let _ = auto::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), svc)
                    .await;
            });
        }
    });
    port
}

/// A gateway whose pool has the one provider `vendor` at `dial`.
async fn gateway(dial: ProviderDial) -> TestGateway {
    let store = Store::new();
    store.upsert_inference_pool(pool(vec![Provider::new(VENDOR, dial)]));
    TestGateway::start(store).await
}

fn header<'a, B>(resp: &'a Response<B>, name: &str) -> &'a str {
    resp.headers()
        .get(name)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
}

/// The model of a chat completion body.
fn model_of(body: &[u8]) -> String {
    let json: serde_json::Value = serde_json::from_slice(body).unwrap();
    json["model"].as_str().unwrap().to_owned()
}

#[tokio::test]
async fn http1_round_trip() {
    let upstream = spawn_echo().await;
    let gw = gateway(dial("localhost", upstream)).await;

    let resp = gw.chat(VENDOR).await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(header(&resp, "x-echo-request"), format!("POST {CHAT}"));
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(model_of(&body), "vendor-model");

    gw.shutdown().await;
}

#[tokio::test]
async fn http2_prior_knowledge_round_trip() {
    let upstream = spawn_echo().await;
    let gw = gateway(dial("localhost", upstream)).await;

    let client: Client<_, Full<Bytes>> = Client::builder(TokioExecutor::new())
        .http2_only(true)
        .build_http();
    let req = gw.request().body(Full::new(chat_body(VENDOR))).unwrap();
    let resp = client.request(req).await.expect("h2 request failed");
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.version(), http::Version::HTTP_2);
    assert_eq!(header(&resp, "x-echo-request"), format!("POST {CHAT}"));

    gw.shutdown().await;
}

/// A provider is addressed as itself, not as the host that the client
/// asked for, and its path prefix goes ahead of the request path.
#[tokio::test]
async fn a_provider_gets_its_own_host_and_its_prefix() {
    let upstream = spawn_echo().await;
    let gw = gateway(ProviderDial {
        path_prefix: Some("/edge".into()),
        ..dial("localhost", upstream)
    })
    .await;

    let req = Request::post(format!("{}?a=1", gw.url()))
        .header("host", "gateway.example.com")
        .body(Full::new(chat_body(VENDOR)))
        .unwrap();
    let resp = support::client()
        .request(req)
        .await
        .expect("request failed");
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        header(&resp, "x-echo-host"),
        format!("localhost:{upstream}")
    );
    assert_eq!(
        header(&resp, "x-echo-request"),
        format!("POST /edge{CHAT}?a=1")
    );

    gw.shutdown().await;
}

/// A hop-by-hop header crosses the gateway in neither direction, and
/// an end-to-end header crosses in both.
#[tokio::test]
async fn hop_by_hop_headers_stop_at_the_gateway() {
    let upstream = spawn_echo().await;
    let gw = gateway(dial("localhost", upstream)).await;

    let req = gw
        .request()
        .header("connection", "x-test-hop")
        .header("x-test-hop", "1")
        .header("x-test-kept", "1")
        .body(Full::new(chat_body(VENDOR)))
        .unwrap();
    let resp = support::client()
        .request(req)
        .await
        .expect("request failed");
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(header(&resp, "x-echo-kept"), "1");
    assert!(resp.headers().get("x-echo-hop").is_none());
    assert!(resp.headers().get("x-upstream-hop").is_none());

    gw.shutdown().await;
}

#[tokio::test]
async fn an_unreachable_provider_gets_a_502() {
    let closed = support::free_port().await;
    let gw = gateway(dial("localhost", closed)).await;

    let resp = gw.chat(VENDOR).await;
    assert_eq!(resp.status(), StatusCode::BAD_GATEWAY);

    gw.shutdown().await;
}

/// The pick rewrites the model, so the upstream gets the length of the
/// rewritten body and not the length that the client declared.
#[tokio::test]
async fn a_rewritten_body_gets_its_own_content_length() {
    let upstream = spawn_echo().await;
    let gw = gateway(dial("localhost", upstream)).await;
    let sent = chat_body("vendor-model").len().to_string();
    assert_ne!(chat_body(VENDOR).len().to_string(), sent);

    let resp = gw.chat(VENDOR).await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(header(&resp, "x-recv-content-length"), sent);

    gw.shutdown().await;
}

/// A chunked upload reaches the upstream with a content length, because
/// the pick buffers the body.
#[tokio::test]
async fn a_chunked_upload_gets_a_content_length() {
    let upstream = spawn_echo().await;
    let gw = gateway(dial("localhost", upstream)).await;

    // A body of two frames has no size hint, so the client sends it
    // chunked.
    let whole = chat_body(VENDOR);
    let (head, tail) = whole.split_at(10);
    let frames: Vec<Result<http_body::Frame<Bytes>, Infallible>> = vec![
        Ok(http_body::Frame::data(Bytes::copy_from_slice(head))),
        Ok(http_body::Frame::data(Bytes::copy_from_slice(tail))),
    ];
    let client: Client<_, StreamBody<_>> = Client::builder(TokioExecutor::new()).build_http();
    let req = gw
        .request()
        .body(StreamBody::new(futures::stream::iter(frames)))
        .unwrap();
    let resp = client.request(req).await.expect("request failed");
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        header(&resp, "x-recv-content-length"),
        chat_body("vendor-model").len().to_string()
    );
    assert_eq!(header(&resp, "x-recv-transfer-encoding"), "none");
    let echoed = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(model_of(&echoed), "vendor-model");

    gw.shutdown().await;
}

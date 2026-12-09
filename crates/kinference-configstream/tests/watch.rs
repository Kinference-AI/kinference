//! `Watch` over a real connection.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use gateway_cp_proto::v1 as pb;
use gateway_cp_proto::v1::config_stream_client::ConfigStreamClient;
use kinference_configstream::config::GatewayConfig;
use kinference_configstream::server::{Listener, ServerState, spawn};
use kinference_configstream::snapshot::Snapshot;
use kinference_configstream::translate::{Workers, translate};
use kinference_policy::gateway_backends::GatewayBackendIndex;
use kinference_policy::resolve::PolicyIndex;
use kinference_policy::secrets::SecretIndex;
use tokio_util::sync::CancellationToken;

fn hello(client_id: &str) -> pb::ConfigRequest {
    pb::ConfigRequest {
        kind: Some(pb::config_request::Kind::Hello(pb::Hello {
            client_id: client_id.into(),
        })),
    }
}

/// A gateway with an empty snapshot gets one empty update with
/// `sync_complete`, and cancelling ends the stream and the server task.
#[tokio::test]
async fn hello_gets_an_empty_sync_and_cancel_ends_the_stream() {
    let state = Arc::new(ServerState::new());
    state.publish(&HashMap::from([(
        ("edge".to_string(), "llm".to_string()),
        Snapshot::default(),
    )]));
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = listener.local_addr().unwrap();
    let cancel = CancellationToken::new();
    let server = spawn(listener, state, cancel.clone());

    let mut client = ConfigStreamClient::connect(format!("http://{addr}"))
        .await
        .expect("connect");
    // The request stream stays open, as gatewayd's does.
    let (req_tx, req_rx) = tokio::sync::mpsc::channel(1);
    req_tx.send(hello("edge/llm")).await.unwrap();
    let mut updates = client
        .watch(tokio_stream::wrappers::ReceiverStream::new(req_rx))
        .await
        .expect("watch")
        .into_inner();

    let first = updates.message().await.expect("status").expect("update");
    assert!(first.upserts.is_empty(), "{:?}", first.upserts);
    assert!(first.removes.is_empty(), "{:?}", first.removes);
    assert!(first.sync_complete);

    cancel.cancel();
    let end = tokio::time::timeout(Duration::from_secs(5), updates.message())
        .await
        .expect("stream ends");
    assert!(matches!(end, Ok(None)), "{end:?}");
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("server task ends")
        .expect("no panic");
}

/// The first sync holds the bind and the listener of a configured listener,
/// and the gateway's selector extension.
#[tokio::test]
async fn hello_gets_the_bind_and_the_listener_of_the_config() {
    let cfg: GatewayConfig = serde_json::from_value(serde_json::json!({
        "selector": {"service": "kinference.kinference.svc:50051"},
        "gateways": [{
            "name": "edge/llm",
            "listeners": [{
                "name": "http",
                "port": 8080,
                "hostname": "llm.example.com",
                "pool": "prod/chat",
            }],
        }],
    }))
    .expect("parses");
    cfg.validate().expect("valid");
    let state = Arc::new(ServerState::new());
    state.publish(
        &translate(
            &cfg,
            &PolicyIndex::listed_empty(),
            &Workers::default(),
            &GatewayBackendIndex::listed_empty(),
            &SecretIndex::listed_empty(),
        )
        .expect("translates"),
    );
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = listener.local_addr().unwrap();
    let cancel = CancellationToken::new();
    let _server = spawn(listener, state, cancel.clone());

    let mut client = ConfigStreamClient::connect(format!("http://{addr}"))
        .await
        .expect("connect");
    let (req_tx, req_rx) = tokio::sync::mpsc::channel(1);
    req_tx.send(hello("edge/llm")).await.unwrap();
    let mut updates = client
        .watch(tokio_stream::wrappers::ReceiverStream::new(req_rx))
        .await
        .expect("watch")
        .into_inner();

    let first = updates.message().await.expect("status").expect("update");
    assert!(first.sync_complete);
    assert!(first.removes.is_empty(), "{:?}", first.removes);
    let mut binds = Vec::new();
    let mut listeners = Vec::new();
    let mut extensions = Vec::new();
    for upsert in first.upserts {
        match upsert.body.expect("body") {
            pb::upsert::Body::Bind(bind) => binds.push((bind.name, bind.port)),
            pb::upsert::Body::Listener(l) => {
                let key = l.key.expect("key");
                listeners.push((key.bind, key.name, l.hostname));
            }
            pb::upsert::Body::Extension(e) => extensions.push((e.namespace, e.class)),
            other => panic!("unexpected upsert: {other:?}"),
        }
    }
    assert_eq!(
        extensions,
        [("edge".to_string(), "kinference_selector".to_string())],
    );
    assert_eq!(binds, [("edge/llm:8080".to_string(), 8080)]);
    assert_eq!(
        listeners,
        [(
            "edge/llm:8080".to_string(),
            "http".to_string(),
            "llm.example.com".to_string(),
        )],
    );
    cancel.cancel();
}

/// A stream gets nothing before the first publish, and then the full sync.
#[tokio::test]
async fn hello_gets_nothing_before_the_first_publish() {
    let state = Arc::new(ServerState::new());
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = listener.local_addr().unwrap();
    let cancel = CancellationToken::new();
    let _server = spawn(listener, state.clone(), cancel.clone());

    let mut client = ConfigStreamClient::connect(format!("http://{addr}"))
        .await
        .expect("connect");
    let (req_tx, req_rx) = tokio::sync::mpsc::channel(1);
    req_tx.send(hello("edge/llm")).await.unwrap();
    // The server answers the call only after the first publish.
    let mut watch =
        std::pin::pin!(client.watch(tokio_stream::wrappers::ReceiverStream::new(req_rx)));
    assert!(
        tokio::time::timeout(Duration::from_millis(200), &mut watch)
            .await
            .is_err(),
        "no answer before the first publish"
    );

    state.publish(&HashMap::from([(
        ("edge".to_string(), "llm".to_string()),
        Snapshot::default(),
    )]));
    let mut updates = tokio::time::timeout(Duration::from_secs(5), watch)
        .await
        .expect("an answer after the first publish")
        .expect("watch")
        .into_inner();
    let first = updates.message().await.expect("status").expect("update");
    assert!(first.sync_complete);
    cancel.cancel();
}

/// A `Hello` whose `client_id` is not `namespace/name` fails the call.
#[tokio::test]
async fn malformed_client_id_is_invalid_argument() {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = listener.local_addr().unwrap();
    let cancel = CancellationToken::new();
    let _server = spawn(listener, Arc::new(ServerState::new()), cancel.clone());

    let mut client = ConfigStreamClient::connect(format!("http://{addr}"))
        .await
        .expect("connect");
    let status = client
        .watch(tokio_stream::once(hello("nope")))
        .await
        .expect_err("rejected");
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    cancel.cancel();
}

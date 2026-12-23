//! `Watch` over a real connection.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use k8s_openapi::ByteString;
use k8s_openapi::api::core::v1::Secret;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kinference_configstream::server::{BlockSource, Listener, LoadSource, ServerState, spawn};
use kinference_configstream::snapshot::Snapshot;
use kinference_configstream::translate::{Fleet, translate};
use kinference_configstream_proto::v1 as pb;
use kinference_configstream_proto::v1::config_stream_client::ConfigStreamClient;
use kinference_policy::resolved::PolicyIndex;
use kinference_resources::crd::{InferencePool, InferenceProvider};
use kinference_resources::resolve::{PoolIndex, RejectionIndex, resolve};
use kinference_resources::secrets::SecretIndex;
use tokio_util::sync::CancellationToken;

fn hello(client_id: &str) -> pb::ConfigRequest {
    pb::ConfigRequest {
        kind: Some(pb::config_request::Kind::Hello(pb::Hello {
            client_id: client_id.into(),
        })),
    }
}

/// An empty snapshot gives one empty update with `sync_complete`, and
/// cancelling ends the stream and the server task.
#[tokio::test]
async fn hello_gets_an_empty_sync_and_cancel_ends_the_stream() {
    let state = Arc::new(ServerState::new());
    state.publish(&Snapshot::default());
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = listener.local_addr().unwrap();
    let cancel = CancellationToken::new();
    let server = spawn(
        listener,
        state,
        BlockSource::default(),
        LoadSource::default(),
        cancel.clone(),
    );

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

/// The kind of an upsert. The match has no wildcard arm, so it names every
/// kind that the stream can send.
fn kind(body: &pb::upsert::Body) -> &'static str {
    match body {
        pb::upsert::Body::Secret(_) => "secret",
        pb::upsert::Body::InferencePool(_) => "inference pool",
        pb::upsert::Body::WorkerSet(_) => "worker set",
        pb::upsert::Body::Worker(_) => "worker",
        pb::upsert::Body::WorkerLoad(_) => "worker load",
    }
}

/// Every client id gets the same snapshot, and a snapshot without an
/// accepted pool is empty.
#[tokio::test]
async fn every_client_gets_the_same_snapshot() {
    let mut snapshot = translate(
        &PolicyIndex::listed_empty(),
        &Fleet::default(),
        &SecretIndex::listed_empty(),
    );
    assert_eq!(snapshot, Snapshot::default());
    snapshot.workers.insert(7, pb::WorkerUpsert::default());
    snapshot.inference_pools.insert(
        kinference_policy::key::InferencePoolKey::new("prod", "chat"),
        pb::InferencePoolUpsert::default(),
    );

    let state = Arc::new(ServerState::new());
    state.publish(&snapshot);
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = listener.local_addr().unwrap();
    let cancel = CancellationToken::new();
    let _server = spawn(
        listener,
        state,
        BlockSource::default(),
        LoadSource::default(),
        cancel.clone(),
    );

    for client_id in ["edge/llm", "inference/kinference-gatewayd"] {
        let mut client = ConfigStreamClient::connect(format!("http://{addr}"))
            .await
            .expect("connect");
        let (req_tx, req_rx) = tokio::sync::mpsc::channel(1);
        req_tx.send(hello(client_id)).await.unwrap();
        let mut updates = client
            .watch(tokio_stream::wrappers::ReceiverStream::new(req_rx))
            .await
            .expect("watch")
            .into_inner();

        let first = updates.message().await.expect("status").expect("update");
        assert!(first.sync_complete);
        assert!(first.removes.is_empty(), "{:?}", first.removes);
        let kinds: Vec<&str> = first
            .upserts
            .iter()
            .map(|u| kind(u.body.as_ref().expect("body")))
            .collect();
        assert_eq!(kinds, ["worker", "inference pool"], "{client_id}");
    }
    cancel.cancel();
}

/// The first sync holds the inference pool with the dial settings of its
/// provider, and the referenced key of the provider's credential Secret.
#[tokio::test]
async fn hello_gets_the_dial_settings_and_the_credential_of_a_provider() {
    let object = |kind: &str, name: &str, spec: serde_json::Value| {
        serde_json::json!({
            "apiVersion": "kinference.buoyant.io/v1alpha1",
            "kind": kind,
            "metadata": {"name": name, "namespace": "prod"},
            "spec": spec,
        })
    };
    let pool: Arc<InferencePool> = serde_json::from_value(object(
        "InferencePool",
        "chat",
        serde_json::json!({"destinations": [{"kind": "InferenceProvider", "name": "gpt"}]}),
    ))
    .expect("a pool");
    let provider: Arc<InferenceProvider> = serde_json::from_value(object(
        "InferenceProvider",
        "gpt",
        serde_json::json!({
            "baseURL": "https://api.openai.com/v1",
            "auth": {"type": "ApiKey", "apiKey": {
                "secretRef": {"name": "openai-key", "key": "token"},
            }},
            "api": "OpenAI",
            "models": [{"name": "gpt-4o"}],
        }),
    ))
    .expect("a provider");
    let secret = Arc::new(Secret {
        metadata: ObjectMeta {
            namespace: Some("prod".to_string()),
            name: Some("openai-key".to_string()),
            ..Default::default()
        },
        data: Some(
            [("token", "sk-1"), ("other", "sk-2")]
                .into_iter()
                .map(|(k, v)| (k.to_string(), ByteString(v.as_bytes().to_vec())))
                .collect(),
        ),
        ..Default::default()
    });
    let policy = resolve(
        &[pool],
        &[],
        &[],
        &[provider],
        Some("prod"),
        &PoolIndex::default(),
        &RejectionIndex::new(),
    );

    let state = Arc::new(ServerState::new());
    state.publish(&translate(
        &policy,
        &Fleet::default(),
        &SecretIndex::build(&[secret]),
    ));
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let addr = listener.local_addr().unwrap();
    let cancel = CancellationToken::new();
    let _server = spawn(
        listener,
        state,
        BlockSource::default(),
        LoadSource::default(),
        cancel.clone(),
    );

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
    let mut pools = Vec::new();
    let mut secrets = Vec::new();
    for upsert in first.upserts {
        match upsert.body.expect("body") {
            pb::upsert::Body::InferencePool(p) => pools.push(p),
            pb::upsert::Body::Secret(s) => secrets.push(s),
            _ => {}
        }
    }
    assert_eq!(pools.len(), 1, "{pools:?}");
    let [
        pb::Destination {
            kind: Some(pb::destination::Kind::Provider(provider)),
        },
    ] = pools[0].destinations.as_slice()
    else {
        panic!("expected one provider destination: {pools:?}");
    };
    assert_eq!(provider.name, "gpt");
    let dial = provider.dial.as_ref().expect("dial settings");
    assert_eq!(dial.host, "api.openai.com");
    assert_eq!(dial.port, 443);
    assert_eq!(dial.path_prefix, "/v1");
    assert_eq!(
        secrets,
        [pb::SecretUpsert {
            namespace: "prod".to_string(),
            name: "openai-key".to_string(),
            r#type: pb::SecretType::Opaque as i32,
            data: HashMap::from([("token".to_string(), b"sk-1".to_vec())]),
        }],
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
    let _server = spawn(
        listener,
        state.clone(),
        BlockSource::default(),
        LoadSource::default(),
        cancel.clone(),
    );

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

    state.publish(&Snapshot::default());
    let mut updates = tokio::time::timeout(Duration::from_secs(5), watch)
        .await
        .expect("an answer after the first publish")
        .expect("watch")
        .into_inner();
    let first = updates.message().await.expect("status").expect("update");
    assert!(first.sync_complete);
    cancel.cancel();
}

use super::*;

use std::collections::HashMap;

use gateway_state::{InferencePoolKey, SecretKey};
use kinference_policy::PoolKey;

/// A stream whose first update held no worker.
fn idle_stream() -> BlockStream {
    BlockStream::new(
        BlockSource::default(),
        LoadSource::default(),
        &snapshot_to_bootstrap(&Snapshot::default()),
    )
}

/// A snapshot of one certificate secret `demo/{name}`.
fn slice_with_secret(name: &str, cert: &str) -> Snapshot {
    let mut snap = Snapshot::default();
    snap.secrets.insert(
        SecretKey::new("demo", name),
        pb::SecretUpsert {
            namespace: "demo".into(),
            name: name.into(),
            r#type: pb::SecretType::Tls as i32,
            data: HashMap::from([
                ("tls.crt".to_string(), cert.as_bytes().to_vec()),
                ("tls.key".to_string(), b"key".to_vec()),
            ]),
        },
    );
    snap
}

/// One resource of every kind except an extension.
fn slice_with_every_entity() -> Snapshot {
    let mut snap = slice_with_secret("tls", "cert");
    snap.worker_sets.insert(
        PoolKey::namespaced("demo", "set"),
        pb::WorkerSetUpsert::default(),
    );
    snap.workers.insert(1, pb::WorkerUpsert::default());
    snap.inference_pools.insert(
        InferencePoolKey::new("demo", "pool"),
        pb::InferencePoolUpsert::default(),
    );
    snap
}

#[test]
fn bootstrap_before_a_publish_is_empty_sync_complete() {
    let state = ServerState::new();
    let update = state.bootstrap();
    assert!(update.upserts.is_empty(), "{:?}", update.upserts);
    assert!(update.removes.is_empty(), "{:?}", update.removes);
    assert!(update.sync_complete);
}

#[test]
fn bootstrap_carries_every_entity_in_the_slice() {
    let state = ServerState::new();
    state.publish(&slice_with_every_entity());

    let update = state.bootstrap();
    assert!(update.removes.is_empty(), "{:?}", update.removes);
    assert!(update.sync_complete);

    let has = |pred: fn(&pb::upsert::Body) -> bool| {
        update
            .upserts
            .iter()
            .filter_map(|u| u.body.as_ref())
            .any(pred)
    };
    assert_eq!(update.upserts.len(), 4, "one upsert per entity kind");
    assert!(has(|b| matches!(b, pb::upsert::Body::Secret(_))), "secret");
    assert!(
        has(|b| matches!(b, pb::upsert::Body::WorkerSet(_))),
        "worker set"
    );
    assert!(has(|b| matches!(b, pb::upsert::Body::Worker(_))), "worker");
    assert!(
        has(|b| matches!(b, pb::upsert::Body::InferencePool(_))),
        "inference pool"
    );
}

#[tokio::test]
async fn publish_emits_diff_to_existing_subscriber() {
    let state = ServerState::new();
    let mut rx = state.subscribe();

    state.publish(&slice_with_secret("s", "one"));

    let delta = rx.recv().await.expect("delta received");
    assert_eq!(delta.upserts.len(), 1);
    assert!(!delta.sync_complete);
}

#[tokio::test]
async fn publish_with_no_subscribers_does_not_fail() {
    let state = ServerState::new();
    state.publish(&slice_with_secret("s", "one"));
}

#[tokio::test]
async fn an_empty_snapshot_emits_every_remove() {
    let state = ServerState::new();
    state.publish(&slice_with_secret("s", "one"));

    let mut rx = state.subscribe();

    state.publish(&Snapshot::default());

    let delta = rx.recv().await.expect("delta received");
    assert!(delta.upserts.is_empty(), "{:?}", delta.upserts);
    assert_eq!(delta.removes.len(), 1);
}

#[tokio::test]
async fn changed_value_yields_upsert_delta() {
    let state = ServerState::new();
    state.publish(&slice_with_secret("s", "one"));

    let mut rx = state.subscribe();

    state.publish(&slice_with_secret("s", "two"));

    let delta = rx.recv().await.expect("delta received");
    assert_eq!(delta.upserts.len(), 1);
    assert!(delta.removes.is_empty(), "{:?}", delta.removes);
}

#[tokio::test]
async fn a_stream_closes_with_data_loss_on_lag() {
    use std::time::Duration;

    // Ten sends into a channel of two, before the forwarder polls, make
    // the first `recv` return `Lagged`.
    let (sender, rx) = broadcast::channel::<pb::ConfigUpdate>(2);
    let (tx, mut consumer) = mpsc::channel::<Result<pb::ConfigUpdate, Status>>(16);

    for _ in 0..10 {
        let _ = sender.send(pb::ConfigUpdate {
            upserts: Vec::new(),
            removes: Vec::new(),
            sync_complete: false,
            block_batches: Vec::new(),
        });
    }

    let handle =
        tokio::spawn(idle_stream().run(rx, tx, "demo/api".to_string(), CancellationToken::new()));

    let msg = tokio::time::timeout(Duration::from_secs(1), consumer.recv())
        .await
        .expect("got a message in time")
        .expect("channel still open");
    let status = msg.expect_err("expected Err(Status)");
    assert_eq!(status.code(), tonic::Code::DataLoss);

    let closed = tokio::time::timeout(Duration::from_secs(1), consumer.recv())
        .await
        .expect("recv resolves");
    assert!(closed.is_none(), "stream should close after DataLoss");

    tokio::time::timeout(Duration::from_secs(1), handle)
        .await
        .expect("forwarder exits")
        .expect("no panic");
}

#[tokio::test]
async fn subscribe_before_publish_avoids_missing_delta() {
    let state = ServerState::new();

    let mut rx = state.subscribe();
    state.publish(&slice_with_secret("s", "one"));

    let bootstrap = state.bootstrap();
    assert_eq!(bootstrap.upserts.len(), 1);
    let delta = rx.recv().await.expect("delta received");
    assert_eq!(delta.upserts.len(), 1);
}

#[tokio::test]
async fn a_stream_returns_on_cancel() {
    let (_sender, rx) = broadcast::channel::<pb::ConfigUpdate>(2);
    let (tx, mut consumer) = mpsc::channel::<Result<pb::ConfigUpdate, Status>>(16);
    let cancel = CancellationToken::new();
    let handle = tokio::spawn(idle_stream().run(rx, tx, "demo/api".to_string(), cancel.clone()));

    cancel.cancel();
    handle.await.expect("no panic");
    assert!(consumer.recv().await.is_none(), "stream should close");
}

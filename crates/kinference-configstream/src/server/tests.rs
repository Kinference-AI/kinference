use super::*;

use gateway_state::{BackendKey, BindKey, ListenerKey, RouteKey, SecretKey};

/// A stream whose first update held no worker.
fn idle_stream() -> BlockStream {
    BlockStream::new(
        BlockSource::default(),
        LoadSource::default(),
        &snapshot_to_bootstrap(&Snapshot::default()),
    )
}

fn bind_upsert(name: &str, port: u32) -> pb::BindUpsert {
    pb::BindUpsert {
        name: name.into(),
        address: "0.0.0.0".into(),
        port,
        bind_protocol: pb::BindProtocol::Http as i32,
    }
}

fn slice_with_bind(name: &str, port: u32) -> Snapshot {
    let mut snap = Snapshot::default();
    snap.binds
        .insert(BindKey::new(name), bind_upsert(name, port));
    snap
}

/// One resource of every kind except an extension.
fn slice_with_every_entity() -> Snapshot {
    let mut snap = slice_with_bind("b", 443);
    snap.backends.insert(
        BackendKey::new("be"),
        pb::BackendUpsert {
            name: "be".into(),
            kind: Some(pb::backend_upsert::Kind::EndpointSet(pb::EndpointSet {
                endpoints: vec![],
                protocol: pb::BackendProtocol::Http1 as i32,
            })),
        },
    );
    snap.secrets.insert(
        SecretKey::new("demo", "tls"),
        pb::SecretUpsert {
            namespace: "demo".into(),
            name: "tls".into(),
            r#type: pb::SecretType::Tls as i32,
            data: HashMap::from([
                ("tls.crt".to_string(), b"cert".to_vec()),
                ("tls.key".to_string(), b"key".to_vec()),
            ]),
        },
    );
    snap.listeners.insert(
        ListenerKey::new(BindKey::new("b"), "l"),
        pb::ListenerUpsert {
            key: Some(pb::ListenerKey {
                bind: "b".into(),
                name: "l".into(),
            }),
            hostname: String::new(),
            has_hostname: false,
            tls: None,
        },
    );
    snap.routes.insert(
        RouteKey::new(ListenerKey::new(BindKey::new("b"), "l"), "r"),
        pb::HttpRouteUpsert {
            key: Some(pb::RouteKey {
                bind: "b".into(),
                listener: "l".into(),
                name: "r".into(),
            }),
            matches: vec![],
            backend_refs: vec![],
            filters: vec![],
            inference_pool: None,
        },
    );
    snap
}

#[test]
fn bootstrap_for_unknown_gateway_is_empty_sync_complete() {
    let state = ServerState::new();
    let update = state.bootstrap(&("ns".into(), "missing".into()));
    assert!(update.upserts.is_empty(), "{:?}", update.upserts);
    assert!(update.removes.is_empty(), "{:?}", update.removes);
    assert!(update.sync_complete);
}

#[test]
fn bootstrap_carries_every_entity_in_the_slice() {
    let state = ServerState::new();
    let mut next = HashMap::new();
    next.insert(
        ("demo".to_string(), "api".to_string()),
        slice_with_every_entity(),
    );
    state.publish(&next);

    let update = state.bootstrap(&("demo".into(), "api".into()));
    assert!(update.removes.is_empty(), "{:?}", update.removes);
    assert!(update.sync_complete);

    let has = |pred: fn(&pb::upsert::Body) -> bool| {
        update
            .upserts
            .iter()
            .filter_map(|u| u.body.as_ref())
            .any(pred)
    };
    assert_eq!(update.upserts.len(), 5, "one upsert per entity kind");
    assert!(has(|b| matches!(b, pb::upsert::Body::Bind(_))), "bind");
    assert!(
        has(|b| matches!(b, pb::upsert::Body::Backend(_))),
        "backend"
    );
    assert!(has(|b| matches!(b, pb::upsert::Body::Secret(_))), "secret");
    assert!(
        has(|b| matches!(b, pb::upsert::Body::Listener(_))),
        "listener"
    );
    assert!(
        has(|b| matches!(b, pb::upsert::Body::HttpRoute(_))),
        "route"
    );
}

#[tokio::test]
async fn publish_emits_diff_to_existing_subscriber() {
    let state = ServerState::new();
    let gw_id = ("demo".to_string(), "api".to_string());
    let mut rx = state.subscribe(&gw_id);

    let mut next = HashMap::new();
    next.insert(gw_id.clone(), slice_with_bind("b", 80));
    state.publish(&next);

    let delta = rx.recv().await.expect("delta received");
    assert_eq!(delta.upserts.len(), 1);
    assert!(!delta.sync_complete);
}

#[tokio::test]
async fn publish_with_no_subscribers_does_not_fail() {
    let state = ServerState::new();
    let mut next = HashMap::new();
    next.insert(
        ("demo".to_string(), "api".to_string()),
        slice_with_bind("b", 80),
    );
    state.publish(&next);
}

#[tokio::test]
async fn gateway_disappearance_emits_all_removes() {
    let state = ServerState::new();
    let gw_id = ("demo".to_string(), "api".to_string());

    let mut next = HashMap::new();
    next.insert(gw_id.clone(), slice_with_bind("b", 80));
    state.publish(&next);

    let mut rx = state.subscribe(&gw_id);

    state.publish(&HashMap::new());

    let delta = rx.recv().await.expect("delta received");
    assert!(delta.upserts.is_empty(), "{:?}", delta.upserts);
    assert_eq!(delta.removes.len(), 1);
}

#[tokio::test]
async fn changed_value_yields_upsert_delta() {
    let state = ServerState::new();
    let gw_id = ("demo".to_string(), "api".to_string());

    let mut first = HashMap::new();
    first.insert(gw_id.clone(), slice_with_bind("b", 80));
    state.publish(&first);

    let mut rx = state.subscribe(&gw_id);

    let mut second = HashMap::new();
    second.insert(gw_id.clone(), slice_with_bind("b", 81));
    state.publish(&second);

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
    let gw_id = ("demo".to_string(), "api".to_string());

    let mut rx = state.subscribe(&gw_id);
    let mut next = HashMap::new();
    next.insert(gw_id.clone(), slice_with_bind("b", 80));
    state.publish(&next);

    let bootstrap = state.bootstrap(&gw_id);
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

//! In-process `tonic` server scripted per `client_id`, driven by the
//! real `gateway_cp_client::run`.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use gateway_state::{SecretKey, Store};
use kinference_configstream_proto::v1 as pb;
use kinference_configstream_proto::v1::config_stream_server::{ConfigStream, ConfigStreamServer};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, oneshot, watch};
use tokio::time::{sleep, timeout};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::{Endpoint, Server};
use tonic::{Request, Response, Status, Streaming};

// ---------------- fake server ----------------

/// Batches emitted after Hello on one connection.
type Script = Vec<pb::ConfigUpdate>;

#[derive(Default)]
struct ServerState {
    /// Per-`client_id` queue; each Stream call pops the front.
    scripts: HashMap<String, Vec<Script>>,
    last_client_id: Option<String>,
    connect_count: usize,
    /// Keep the stream open once the script is exhausted, the way a
    /// real CP does between publishes. Off by default: most tests
    /// want the stream to close so the client moves to the next
    /// script.
    hold_open: bool,
}

struct FakeCp {
    state: Arc<Mutex<ServerState>>,
}

#[tonic::async_trait]
impl ConfigStream for FakeCp {
    type WatchStream = ReceiverStream<Result<pb::ConfigUpdate, Status>>;

    async fn watch(
        &self,
        request: Request<Streaming<pb::ConfigRequest>>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        let mut req_stream = request.into_inner();
        let state = self.state.clone();

        let first = req_stream.message().await?;
        let client_id = match first.and_then(|r| r.kind) {
            Some(pb::config_request::Kind::Hello(h)) => h.client_id,
            _ => return Err(Status::invalid_argument("expected Hello first")),
        };

        let (script, hold_open): (Script, bool) = {
            let mut state = state.lock().await;
            state.last_client_id = Some(client_id.clone());
            state.connect_count += 1;
            let hold_open = state.hold_open;
            let script = state
                .scripts
                .get_mut(&client_id)
                .and_then(|queue| {
                    if queue.is_empty() {
                        None
                    } else {
                        Some(queue.remove(0))
                    }
                })
                .unwrap_or_default();
            (script, hold_open)
        };

        let (tx, rx) = tokio::sync::mpsc::channel(16);
        tokio::spawn(async move {
            for update in script {
                if tx.send(Ok(update)).await.is_err() {
                    return;
                }
            }
            if hold_open {
                // Park holding the sender: the stream stays open with
                // nothing on it, which is the state a data plane spends
                // almost all of its life in.
                tx.closed().await;
            }
            // Dropping tx closes the stream and the client reconnects.
        });

        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

async fn spawn_server(state: Arc<Mutex<ServerState>>) -> (Endpoint, oneshot::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr: SocketAddr = listener.local_addr().unwrap();

    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let svc = ConfigStreamServer::new(FakeCp { state });

    tokio::spawn(async move {
        Server::builder()
            .add_service(svc)
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(listener),
                async {
                    let _ = shutdown_rx.await;
                },
            )
            .await
            .unwrap();
    });

    sleep(Duration::from_millis(50)).await;

    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    (endpoint, shutdown_tx)
}

// ---------------- fixture builders ----------------

/// An opaque secret `demo/{name}` with the one value `value`. A test
/// reads the value back to tell two versions of the secret apart.
fn secret_upsert(name: &str, value: u16) -> pb::Upsert {
    pb::Upsert {
        body: Some(pb::upsert::Body::Secret(pb::SecretUpsert {
            namespace: "demo".into(),
            name: name.into(),
            r#type: pb::SecretType::Opaque as i32,
            data: HashMap::from([("v".to_string(), value.to_string().into_bytes())]),
        })),
    }
}

/// The value of the secret `demo/{name}` in `store`.
fn value_of(store: &Store, name: &str) -> Option<u16> {
    let secret = store.read().secret(&SecretKey::new("demo", name))?;
    let value = secret.as_opaque()?.get("v")?;
    value.expose_str()?.parse().ok()
}

fn batch(upserts: Vec<pb::Upsert>, removes: Vec<pb::Remove>, sync: bool) -> pb::ConfigUpdate {
    pb::ConfigUpdate {
        upserts,
        removes,
        sync_complete: sync,
        block_batches: Vec::new(),
    }
}

/// Drive the client until `condition(store)` holds or `deadline`
/// expires. The returned `Sender` shuts the client task down.
async fn run_until<F>(
    endpoint: Endpoint,
    client_id: &str,
    store: Store,
    condition: F,
    deadline: Duration,
) -> oneshot::Sender<()>
where
    F: Fn(&Store) -> bool + Send + 'static,
{
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let cid = client_id.to_string();
    let store_clone = store.clone();
    let (ready_tx, _ready_rx) = watch::channel(false);
    tokio::spawn(async move {
        let _ = gateway_cp_client::run(endpoint, cid, store_clone, ready_tx, async {
            let _ = shutdown_rx.await;
        })
        .await;
    });

    let polled = timeout(deadline, async {
        loop {
            if condition(&store) {
                return;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
    polled.expect("condition not met within deadline");
    shutdown_tx
}

// ---------------- blackhole proxy ----------------

/// A TCP proxy that can stop forwarding without closing either
/// socket: both ends stay ESTABLISHED and everything sent after the
/// flip is dropped on the floor. That is what a dropped conntrack
/// entry, an idle-timing LB or a vanished node looks like to the
/// client, and it is the one failure an h2 reader cannot observe for
/// itself: no FIN, no RST, just silence.
///
/// Only the flows that are live when the flip happens are
/// blackholed; connections opened afterwards are proxied normally,
/// so the client's reconnect gets through. That is what
/// `mark_unchanged` buys: a cloned receiver inherits its parent's
/// seen version, not the current one, so without it every later
/// connection would see the same flip and the client could never
/// recover.
async fn spawn_blackhole_proxy(upstream: SocketAddr) -> (Endpoint, watch::Sender<bool>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (flip_tx, flip_rx) = watch::channel(false);

    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            let Ok(mut server) = TcpStream::connect(upstream).await else {
                return;
            };
            let mut flip = flip_rx.clone();
            flip.mark_unchanged();
            tokio::spawn(async move {
                let (mut client_rx, mut client_tx) = client.split();
                let (mut server_rx, mut server_tx) = server.split();
                tokio::select! {
                    _ = tokio::io::copy(&mut client_rx, &mut server_tx) => {}
                    _ = tokio::io::copy(&mut server_rx, &mut client_tx) => {}
                    _ = flip.changed() => {
                        // Park, holding both sockets open: dropping
                        // them here would close the connection and
                        // hand the client the very signal under test.
                        std::future::pending::<()>().await;
                    }
                }
            });
        }
    });

    let endpoint = gateway_cp_client::endpoint(format!("http://{addr}")).unwrap();
    (endpoint, flip_tx)
}

// ---------------- tests ----------------

#[tokio::test]
async fn bootstrap_converges_store() {
    let state = Arc::new(Mutex::new(ServerState::default()));
    {
        let mut s = state.lock().await;
        s.scripts.insert(
            "demo/api-gw".to_string(),
            vec![vec![batch(
                vec![secret_upsert("a", 80), secret_upsert("b", 81)],
                vec![],
                true,
            )]],
        );
    }

    let (endpoint, server_stop) = spawn_server(state.clone()).await;
    let store = Store::new();

    let client_stop = run_until(
        endpoint,
        "demo/api-gw",
        store.clone(),
        |s| value_of(s, "b").is_some(),
        Duration::from_secs(5),
    )
    .await;

    assert_eq!(value_of(&store, "a"), Some(80));
    assert_eq!(value_of(&store, "b"), Some(81));

    let _ = client_stop.send(());
    let _ = server_stop.send(());
}

#[tokio::test]
async fn client_id_is_forwarded_to_server() {
    let state = Arc::new(Mutex::new(ServerState::default()));
    {
        let mut s = state.lock().await;
        s.scripts.insert(
            "ns/the-gw".to_string(),
            vec![vec![batch(vec![], vec![], true)]],
        );
    }

    let (endpoint, server_stop) = spawn_server(state.clone()).await;
    let store = Store::new();

    let client_stop = run_until(
        endpoint,
        "ns/the-gw",
        store.clone(),
        {
            let state = state.clone();
            move |_| {
                state
                    .try_lock()
                    .is_ok_and(|s| s.connect_count >= 1 && s.last_client_id.is_some())
            }
        },
        Duration::from_secs(5),
    )
    .await;

    let seen = state.lock().await.last_client_id.clone();
    assert_eq!(seen.as_deref(), Some("ns/the-gw"));

    let _ = client_stop.send(());
    let _ = server_stop.send(());
}

#[tokio::test]
async fn empty_initial_snapshot_leaves_store_empty() {
    let state = Arc::new(Mutex::new(ServerState::default()));
    {
        let mut s = state.lock().await;
        s.scripts.insert(
            "ns/missing".to_string(),
            vec![vec![batch(vec![], vec![], true)]],
        );
    }

    let (endpoint, server_stop) = spawn_server(state.clone()).await;
    let store = Store::new();

    let client_stop = run_until(
        endpoint,
        "ns/missing",
        store.clone(),
        {
            let state = state.clone();
            move |_| state.try_lock().is_ok_and(|s| s.connect_count >= 1)
        },
        Duration::from_secs(5),
    )
    .await;

    sleep(Duration::from_millis(100)).await;
    assert_eq!(store.read().registered_secret_keys().count(), 0);

    let _ = client_stop.send(());
    let _ = server_stop.send(());
}

#[tokio::test]
async fn readiness_latches_on_sync_complete_and_survives_reconnect() {
    let state = Arc::new(Mutex::new(ServerState::default()));
    {
        let mut s = state.lock().await;
        s.scripts.insert(
            "ns/ready".to_string(),
            vec![
                // Session 1: a batch without sync_complete, then the
                // stream closes. Readiness must not flip.
                vec![batch(vec![], vec![], false)],
                // Session 2 (after reconnect): the sync batch.
                vec![batch(vec![], vec![], true)],
                // Later sessions fall back to the empty default,
                // closing immediately and forcing more reconnects.
            ],
        );
    }

    let (endpoint, server_stop) = spawn_server(state.clone()).await;
    let store = Store::new();
    let (ready_tx, ready_rx) = watch::channel(false);
    let (client_stop, shutdown_rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        let _ = gateway_cp_client::run(endpoint, "ns/ready".to_string(), store, ready_tx, async {
            let _ = shutdown_rx.await;
        })
        .await;
    });

    let connected = |n: usize| {
        let state = state.clone();
        async move {
            timeout(Duration::from_secs(10), async {
                loop {
                    if state.lock().await.connect_count >= n {
                        return;
                    }
                    sleep(Duration::from_millis(25)).await;
                }
            })
            .await
            .expect("connect count not reached within deadline");
        }
    };

    // Session 1 applied a batch but never sent sync_complete; the
    // reconnect backoff (>= 400ms) leaves ample room to observe the
    // still-unready state right after the first connect.
    connected(1).await;
    assert!(!*ready_rx.borrow(), "ready before any sync_complete");

    // Session 2 sends sync_complete: the latch flips.
    timeout(Duration::from_secs(10), async {
        loop {
            if *ready_rx.borrow() {
                return;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("never became ready");

    // Two more reconnects (empty scripts, no sync_complete): the
    // latch must hold.
    connected(4).await;
    assert!(*ready_rx.borrow(), "readiness lost across reconnects");

    let _ = client_stop.send(());
    let _ = server_stop.send(());
}

#[tokio::test]
async fn stale_entities_purged_after_reconnect() {
    let state = Arc::new(Mutex::new(ServerState::default()));
    {
        let mut s = state.lock().await;
        let session_one = batch(
            vec![secret_upsert("kept", 80), secret_upsert("stale", 1)],
            vec![],
            true,
        );
        let session_two = batch(vec![secret_upsert("kept", 80)], vec![], true);
        s.scripts.insert(
            "demo/gw".to_string(),
            vec![vec![session_one], vec![session_two]],
        );
    }

    let (endpoint, server_stop) = spawn_server(state.clone()).await;
    let store = Store::new();

    // Two connects = one reconnect = session_two's sync_complete absorbed.
    let client_stop = run_until(
        endpoint,
        "demo/gw",
        store.clone(),
        {
            let state = state.clone();
            let store = store.clone();
            move |_| {
                let connected_twice = state.try_lock().is_ok_and(|s| s.connect_count >= 2);
                connected_twice && value_of(&store, "stale").is_none()
            }
        },
        Duration::from_secs(10),
    )
    .await;

    assert_eq!(value_of(&store, "stale"), None);
    assert_eq!(value_of(&store, "kept"), Some(80));

    let _ = client_stop.send(());
    let _ = server_stop.send(());
}

/// A blackholed stream is noticed, and the reconnect re-bootstraps.
///
/// Without keepalive on the channel the client parks on `message()`
/// forever: no error, no reconnect, and the store goes on serving the
/// config from before the break while the control plane moves on. The
/// assertion is the reconnect and the secret that comes with it,
/// since a reconnect is the only thing that puts a data plane back in
/// step.
///
/// Builds its endpoint through `gateway_cp_client::endpoint`, so it
/// exercises the production keepalive values; that is also why it
/// takes upwards of 15 seconds to fail over.
#[tokio::test]
async fn blackholed_stream_is_detected_and_reconnects() {
    let state = Arc::new(Mutex::new(ServerState::default()));
    {
        let mut s = state.lock().await;
        s.hold_open = true;
        s.scripts.insert(
            "demo/gw".to_string(),
            vec![
                // The world before the break.
                vec![batch(vec![secret_upsert("b", 8000)], vec![], true)],
                // What the reconnect has to pick up.
                vec![batch(vec![secret_upsert("b", 8001)], vec![], true)],
            ],
        );
    }

    let (cp_endpoint, server_stop) = spawn_server(state.clone()).await;
    let cp_addr: SocketAddr = cp_endpoint
        .uri()
        .authority()
        .expect("fake CP endpoint has an authority")
        .as_str()
        .parse()
        .expect("fake CP endpoint is host:port");
    let (endpoint, blackhole) = spawn_blackhole_proxy(cp_addr).await;

    let store = Store::new();
    let held = {
        let store = store.clone();
        move || value_of(&store, "b")
    };

    let client_stop = run_until(
        endpoint,
        "demo/gw",
        store.clone(),
        |s| value_of(s, "b").is_some(),
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(held(), Some(8000));

    blackhole.send_replace(true);

    let converged = timeout(Duration::from_secs(45), async {
        loop {
            if held() == Some(8001) {
                return;
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await;
    assert!(
        converged.is_ok(),
        "client never noticed the dead connection; the secret still holds {:?}",
        held()
    );
    assert!(state.lock().await.connect_count >= 2, "no reconnect");

    let _ = client_stop.send(());
    let _ = server_stop.send(());
}

/// A batch that fails to apply ends the session, and the re-bootstrap
/// puts the store back in step.
///
/// Swallowing the error instead leaves the data plane short of a
/// config the CP considers delivered, for good: publishes are diffed
/// against the CP's own previous world, so the batch is never sent
/// again and nothing else will bring it back.
///
/// The unconvertible item here is a bodyless `Upsert`; in a cluster
/// it is usually a Secret carrying something that is not PEM, which
/// the CP forwards because it only checks that `tls.crt` is
/// non-empty. The item ahead of it matters as much as the one
/// behind: `apply_update` is not atomic, so `stale` lands before the
/// batch dies and only `retain` can get rid of it.
#[tokio::test]
async fn failed_apply_ends_the_session_and_re_bootstraps() {
    let state = Arc::new(Mutex::new(ServerState::default()));
    {
        let mut s = state.lock().await;
        s.hold_open = true;
        s.scripts.insert(
            "demo/gw".to_string(),
            vec![
                vec![
                    batch(
                        vec![secret_upsert("kept", 80), secret_upsert("b", 8000)],
                        vec![],
                        true,
                    ),
                    batch(
                        vec![
                            secret_upsert("stale", 9999),
                            pb::Upsert { body: None },
                            secret_upsert("b", 8001),
                        ],
                        vec![],
                        false,
                    ),
                ],
                vec![batch(
                    vec![secret_upsert("kept", 80), secret_upsert("b", 8001)],
                    vec![],
                    true,
                )],
            ],
        );
    }

    let (endpoint, server_stop) = spawn_server(state.clone()).await;
    let store = Store::new();
    let held = {
        let store = store.clone();
        move || value_of(&store, "b")
    };

    let client_stop = run_until(
        endpoint,
        "demo/gw",
        store.clone(),
        {
            let held = held.clone();
            let state = state.clone();
            move |_| state.try_lock().is_ok_and(|s| s.connect_count >= 2) && held() == Some(8001)
        },
        Duration::from_secs(10),
    )
    .await;

    assert_eq!(held(), Some(8001));
    assert!(
        value_of(&store, "stale").is_none(),
        "half-applied item survived the re-bootstrap"
    );

    let _ = client_stop.send(());
    let _ = server_stop.send(());
}

fn worker_set_upsert(name: &str) -> pb::Upsert {
    pb::Upsert {
        body: Some(pb::upsert::Body::WorkerSet(pb::WorkerSetUpsert {
            key: Some(pb::WorkerSetKey {
                namespace: Some("demo".into()),
                name: name.into(),
            }),
            name: format!("demo/{name}"),
            profile: "default".into(),
            predictor: Some(pb::Predictor::default()),
            picker: Some(pb::Picker::default()),
            tokenize_mode: pb::TokenizeMode::Render as i32,
            ..Default::default()
        })),
    }
}

fn worker_upsert(id: u64, set: &str) -> pb::Upsert {
    pb::Upsert {
        body: Some(pb::upsert::Body::Worker(pb::WorkerUpsert {
            worker_id: id,
            worker_set: Some(pb::WorkerSetKey {
                namespace: Some("demo".into()),
                name: set.into(),
            }),
            name: format!("demo/w-{id}"),
            score_addr: format!("10.0.0.{id}:8000"),
            models: vec![pb::WorkerModel {
                name: "qwen".into(),
                context_length: None,
            }],
            synced: true,
            ..Default::default()
        })),
    }
}

/// A worker that the sync after a reconnect omits leaves the pool's
/// registry.
#[tokio::test]
async fn a_reconnect_purges_a_worker_that_the_sync_omits() {
    let state = Arc::new(Mutex::new(ServerState::default()));
    {
        let mut s = state.lock().await;
        let session_one = batch(
            vec![
                worker_set_upsert("h100"),
                worker_upsert(1, "h100"),
                worker_upsert(2, "h100"),
            ],
            vec![],
            true,
        );
        let session_two = batch(
            vec![worker_set_upsert("h100"), worker_upsert(2, "h100")],
            vec![],
            true,
        );
        s.scripts.insert(
            "demo/gw".to_string(),
            vec![vec![session_one], vec![session_two]],
        );
    }

    let (endpoint, server_stop) = spawn_server(state.clone()).await;
    let store = Store::new();
    let workers = |store: &Store| {
        let pools = store.fleet().handles.pools.snapshot();
        let mut ids: Vec<u64> = pools.iter().flat_map(|p| p.registry.ids()).collect();
        ids.sort_unstable();
        ids
    };

    let client_stop = run_until(
        endpoint,
        "demo/gw",
        store.clone(),
        {
            let state = state.clone();
            move |store| {
                let connected_twice = state.try_lock().is_ok_and(|s| s.connect_count >= 2);
                connected_twice && workers(store) == [2]
            }
        },
        Duration::from_secs(10),
    )
    .await;

    assert_eq!(store.fleet().handles.pools.snapshot().len(), 1);
    assert_eq!(
        store.read().registered_worker_ids().collect::<Vec<_>>(),
        [2]
    );

    let _ = client_stop.send(());
    let _ = server_stop.send(());
}

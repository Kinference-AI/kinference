//! The `Watch` handler, the state that it serves from, and the publisher
//! that fills the state.
//!
//! [`ServerState`] holds the last published snapshot of each gateway and one
//! broadcast channel for each gateway. A handler subscribes to the gateway's
//! channel before it reads the snapshot, so a concurrent `publish` arrives as
//! a later update instead of being lost.
//!
//! A handler sends nothing before the first `publish`. The data plane
//! removes every resource that its first sync omits, so the first sync must
//! wait until the publisher has seen every source.

use std::collections::{HashMap, HashSet};
use std::error::Error as StdError;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use gateway_cp_proto::v1 as pb;
use gateway_cp_proto::v1::config_stream_server::{ConfigStream, ConfigStreamServer};
use parking_lot::RwLock;
use tokio::sync::{broadcast, mpsc, watch};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status, Streaming};

use crate::snapshot::{GatewayId, Snapshot, diff, parse_gateway_id};

mod publisher;

pub use publisher::{PublisherHandles, spawn_publisher};

const BROADCAST_CAPACITY: usize = 64;
const CLIENT_QUEUE_CAPACITY: usize = 16;
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(5);

/// The snapshots that `publish` writes and the `Watch` handlers read.
pub struct ServerState {
    world: RwLock<HashMap<GatewayId, Snapshot>>,
    channels: RwLock<HashMap<GatewayId, broadcast::Sender<pb::ConfigUpdate>>>,
    /// True from the first `publish` on.
    synced: watch::Sender<bool>,
}

impl Default for ServerState {
    fn default() -> Self {
        Self {
            world: RwLock::default(),
            channels: RwLock::default(),
            synced: watch::channel(false).0,
        }
    }
}

impl ServerState {
    pub fn new() -> Self {
        Self::default()
    }

    /// Resolves after the first `publish`.
    async fn wait_synced(&self) {
        let mut synced = self.synced.subscribe();
        // The sender lives in `self`, so the channel can't close here.
        let _ = synced.wait_for(|synced| *synced).await;
    }

    /// Replaces every snapshot with `next`, and sends each gateway's
    /// difference from its previous snapshot to the gateway's streams.
    pub fn publish(&self, next: &HashMap<GatewayId, Snapshot>) {
        let prev = {
            let mut world = self.world.write();
            std::mem::replace(&mut *world, next.clone())
        };

        let mut ids: HashSet<&GatewayId> = HashSet::new();
        ids.extend(prev.keys());
        ids.extend(next.keys());

        let empty = Snapshot::default();
        for id in ids {
            let prev_slice = prev.get(id).unwrap_or(&empty);
            let next_slice = next.get(id).unwrap_or(&empty);
            let Some(batch) = diff(prev_slice, next_slice) else {
                continue;
            };
            // A send fails only without receivers. The next stream starts
            // from `world`.
            let _ = self.channel_for(id).send(batch);
        }
        self.synced.send_replace(true);
    }

    /// Call before `bootstrap`, so that no update between the two is lost.
    fn subscribe(&self, gw_id: &GatewayId) -> broadcast::Receiver<pb::ConfigUpdate> {
        self.channel_for(gw_id).subscribe()
    }

    /// The first update of a stream. A gateway without a snapshot gets an
    /// empty update, so that the data plane stops waiting for its first sync.
    fn bootstrap(&self, gw_id: &GatewayId) -> pb::ConfigUpdate {
        let world = self.world.read();
        match world.get(gw_id) {
            Some(snap) => snapshot_to_bootstrap(snap),
            None => pb::ConfigUpdate {
                upserts: Vec::new(),
                removes: Vec::new(),
                sync_complete: true,
            },
        }
    }

    fn channel_for(&self, gw_id: &GatewayId) -> broadcast::Sender<pb::ConfigUpdate> {
        if let Some(s) = self.channels.read().get(gw_id) {
            return s.clone();
        }
        let mut channels = self.channels.write();
        channels
            .entry(gw_id.clone())
            .or_insert_with(|| broadcast::channel(BROADCAST_CAPACITY).0)
            .clone()
    }
}

/// A bound socket for the config stream.
pub struct Listener(TcpIncoming);

impl Listener {
    pub fn bind(addr: SocketAddr) -> std::io::Result<Self> {
        TcpIncoming::bind(addr).map(|incoming| Self(incoming.with_nodelay(Some(true))))
    }

    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.0.local_addr()
    }
}

/// Serves `Watch` on `listener` until `cancel` fires. Cancelling ends every
/// open stream, so the returned task finishes.
pub fn spawn(
    listener: Listener,
    state: Arc<ServerState>,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    let service = ConfigStreamService {
        state,
        cancel: cancel.clone(),
    };
    tokio::spawn(async move {
        let served = Server::builder()
            .http2_keepalive_interval(Some(KEEPALIVE_INTERVAL))
            .http2_keepalive_timeout(Some(KEEPALIVE_TIMEOUT))
            .add_service(ConfigStreamServer::new(service))
            .serve_with_incoming_shutdown(listener.0, cancel.cancelled_owned())
            .await;
        if let Err(err) = served {
            tracing::error!(error = &err as &dyn StdError, "config stream server failed");
        }
    })
}

struct ConfigStreamService {
    state: Arc<ServerState>,
    cancel: CancellationToken,
}

#[tonic::async_trait]
impl ConfigStream for ConfigStreamService {
    type WatchStream =
        Pin<Box<dyn tokio_stream::Stream<Item = Result<pb::ConfigUpdate, Status>> + Send>>;

    async fn watch(
        &self,
        request: Request<Streaming<pb::ConfigRequest>>,
    ) -> Result<Response<Self::WatchStream>, Status> {
        let mut req_stream = request.into_inner();

        let gw_id = tokio::select! {
            hello = read_hello(&mut req_stream) => hello?,
            () = self.cancel.cancelled() => return Err(Status::unavailable("shutting down")),
        };
        let gateway = format!("{}/{}", gw_id.0, gw_id.1);
        tracing::info!(%gateway, "data plane connected");

        tokio::select! {
            () = self.state.wait_synced() => {}
            () = self.cancel.cancelled() => return Err(Status::unavailable("shutting down")),
        }
        let rx = self.state.subscribe(&gw_id);
        let bootstrap = self.state.bootstrap(&gw_id);

        let (tx, rx_out) = mpsc::channel::<Result<pb::ConfigUpdate, Status>>(CLIENT_QUEUE_CAPACITY);
        if tx.send(Ok(bootstrap)).await.is_ok() {
            tokio::spawn(forward_deltas(rx, tx, gateway, self.cancel.clone()));
        }
        Ok(Response::new(Box::pin(ReceiverStream::new(rx_out))))
    }
}

/// Forwards updates to one stream until the client leaves or `cancel` fires.
///
/// Each update is relative to what the data plane already holds. A stream
/// that lagged has therefore lost state, and the handler closes the stream
/// with `data_loss` so that the data plane reconnects for a full sync.
async fn forward_deltas(
    mut rx: broadcast::Receiver<pb::ConfigUpdate>,
    tx: mpsc::Sender<Result<pb::ConfigUpdate, Status>>,
    gateway: String,
    cancel: CancellationToken,
) {
    loop {
        let received = tokio::select! {
            received = rx.recv() => received,
            () = cancel.cancelled() => return,
        };
        match received {
            Ok(update) => {
                if tx.send(Ok(update)).await.is_err() {
                    return;
                }
            }
            Err(broadcast::error::RecvError::Lagged(missed)) => {
                tracing::warn!(%gateway, missed, "data plane lagged");
                let _ = tx
                    .send(Err(Status::data_loss(format!(
                        "missed {missed} updates; reconnect to re-bootstrap"
                    ))))
                    .await;
                return;
            }
            Err(broadcast::error::RecvError::Closed) => return,
        }
    }
}

async fn read_hello(stream: &mut Streaming<pb::ConfigRequest>) -> Result<GatewayId, Status> {
    let first = stream
        .message()
        .await?
        .ok_or_else(|| Status::cancelled("stream closed before Hello"))?;
    let Some(pb::config_request::Kind::Hello(hello)) = first.kind else {
        return Err(Status::invalid_argument("expected Hello as first message"));
    };
    parse_gateway_id(&hello.client_id).map_err(|err| Status::invalid_argument(err.to_string()))
}

/// One update with every resource of `snap`, in the order of `diff`.
fn snapshot_to_bootstrap(snap: &Snapshot) -> pb::ConfigUpdate {
    let mut upserts = Vec::with_capacity(
        snap.binds.len()
            + snap.backends.len()
            + snap.secrets.len()
            + snap.extensions.len()
            + snap.listeners.len()
            + snap.routes.len(),
    );
    for b in snap.binds.values() {
        upserts.push(pb::Upsert {
            body: Some(pb::upsert::Body::Bind(b.clone())),
        });
    }
    for b in snap.backends.values() {
        upserts.push(pb::Upsert {
            body: Some(pb::upsert::Body::Backend(b.clone())),
        });
    }
    for s in snap.secrets.values() {
        upserts.push(pb::Upsert {
            body: Some(pb::upsert::Body::Secret(s.clone())),
        });
    }
    for e in snap.extensions.values() {
        upserts.push(pb::Upsert {
            body: Some(pb::upsert::Body::Extension(e.clone())),
        });
    }
    for l in snap.listeners.values() {
        upserts.push(pb::Upsert {
            body: Some(pb::upsert::Body::Listener(l.clone())),
        });
    }
    for r in snap.routes.values() {
        upserts.push(pb::Upsert {
            body: Some(pb::upsert::Body::HttpRoute(r.clone())),
        });
    }
    pb::ConfigUpdate {
        upserts,
        removes: Vec::new(),
        sync_complete: true,
    }
}

#[cfg(test)]
mod tests;

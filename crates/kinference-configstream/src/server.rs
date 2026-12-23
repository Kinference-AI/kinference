//! The `Watch` handler, the state that it serves from, and the publisher
//! that fills the state.
//!
//! [`ServerState`] holds the last published snapshot and one broadcast
//! channel. Every gatewayd gets the same snapshot, and its `client_id`
//! only names it in the log. A handler subscribes to the channel before it
//! reads the snapshot, so a concurrent `publish` arrives as a later update
//! instead of being lost.
//!
//! After its first update, a stream also sends the cached blocks of each
//! worker that it has sent, and those workers' load. `blocks` holds the
//! stream's loop, and `load` holds the load.
//!
//! A handler sends nothing before the first `publish`. The data plane
//! removes every resource that its first sync omits, so the first sync must
//! wait until the publisher has seen every source.

use std::error::Error as StdError;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use kinference_configstream_proto::v1 as pb;
use kinference_configstream_proto::v1::config_stream_server::{ConfigStream, ConfigStreamServer};
use parking_lot::RwLock;
use tokio::sync::{broadcast, mpsc, watch};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status, Streaming};

use crate::snapshot::{Snapshot, diff};

mod blocks;
mod load;
mod publisher;

pub use blocks::BlockSource;
use blocks::BlockStream;
pub use load::LoadSource;
pub use publisher::{PublisherHandles, spawn_publisher};

const BROADCAST_CAPACITY: usize = 64;
const CLIENT_QUEUE_CAPACITY: usize = 16;
const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(5);

/// The snapshot that `publish` writes and the `Watch` handlers read.
pub struct ServerState {
    world: RwLock<Snapshot>,
    channel: broadcast::Sender<pb::ConfigUpdate>,
    /// True from the first `publish` on.
    synced: watch::Sender<bool>,
}

impl Default for ServerState {
    fn default() -> Self {
        Self {
            world: RwLock::default(),
            channel: broadcast::channel(BROADCAST_CAPACITY).0,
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

    /// Replaces the snapshot with `next`, and sends the difference from the
    /// previous snapshot to every stream.
    pub fn publish(&self, next: &Snapshot) {
        let prev = std::mem::replace(&mut *self.world.write(), next.clone());
        if let Some(batch) = diff(&prev, next) {
            // A send fails only without receivers. The next stream starts
            // from `world`.
            let _ = self.channel.send(batch);
        }
        self.synced.send_replace(true);
    }

    /// Call before `bootstrap`, so that no update between the two is lost.
    fn subscribe(&self) -> broadcast::Receiver<pb::ConfigUpdate> {
        self.channel.subscribe()
    }

    /// The first update of a stream: every resource of the snapshot.
    fn bootstrap(&self) -> pb::ConfigUpdate {
        snapshot_to_bootstrap(&self.world.read())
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
    blocks: BlockSource,
    load: LoadSource,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    let service = ConfigStreamService {
        state,
        blocks,
        load,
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
    blocks: BlockSource,
    load: LoadSource,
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

        let gateway = tokio::select! {
            hello = read_hello(&mut req_stream) => hello?,
            () = self.cancel.cancelled() => return Err(Status::unavailable("shutting down")),
        };
        tracing::info!(%gateway, "data plane connected");

        tokio::select! {
            () = self.state.wait_synced() => {}
            () = self.cancel.cancelled() => return Err(Status::unavailable("shutting down")),
        }
        let rx = self.state.subscribe();
        let bootstrap = self.state.bootstrap();

        let stream = BlockStream::new(self.blocks.clone(), self.load.clone(), &bootstrap);

        let (tx, rx_out) = mpsc::channel::<Result<pb::ConfigUpdate, Status>>(CLIENT_QUEUE_CAPACITY);
        if tx.send(Ok(bootstrap)).await.is_ok() {
            tokio::spawn(stream.run(rx, tx, gateway, self.cancel.clone()));
        }
        Ok(Response::new(Box::pin(ReceiverStream::new(rx_out))))
    }
}

/// The `client_id` of the stream's `Hello`.
async fn read_hello(stream: &mut Streaming<pb::ConfigRequest>) -> Result<String, Status> {
    let first = stream
        .message()
        .await?
        .ok_or_else(|| Status::cancelled("stream closed before Hello"))?;
    let Some(pb::config_request::Kind::Hello(hello)) = first.kind else {
        return Err(Status::invalid_argument("expected Hello as first message"));
    };
    Ok(hello.client_id)
}

/// One update with every resource of `snap`, in the order of `diff`.
fn snapshot_to_bootstrap(snap: &Snapshot) -> pb::ConfigUpdate {
    pb::ConfigUpdate {
        upserts: snap.upserts(),
        removes: Vec::new(),
        sync_complete: true,
        block_batches: Vec::new(),
    }
}

#[cfg(test)]
mod tests;

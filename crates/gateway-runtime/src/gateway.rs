use std::pin::pin;
use std::sync::Arc;

use gateway_state::Store;
use tokio::net::TcpListener;
use tokio_util::sync::{CancellationToken, DropGuard};

use crate::accept;
use crate::drain;
use crate::error::RuntimeError;
use crate::metrics::Metrics;
use crate::pick::{self, PickRuntime, Picks};
use crate::proxy::http::HttpClient;

/// The gateway data-plane runtime: one accept loop over the listener
/// that the caller binds.
pub struct Gateway {
    /// Source of truth for the pool, the workers and the providers.
    pub(crate) store: Store,
    /// Process-wide client that dials the upstreams. Every connection
    /// shares its pool.
    pub(crate) http_client: HttpClient,
    /// Metric families the request path records into.
    pub(crate) metrics: Arc<Metrics>,
    /// The router and the body limits, which the request path reads.
    pub(crate) picked: Arc<Picks>,
    /// Stops the router's sweeps when the gateway drops.
    _stop_router: DropGuard,
}

/// What an accepted connection needs to serve its requests. `drain`
/// stays separate, because it is the connection's lifecycle.
#[derive(Clone)]
pub(crate) struct ProxyCtx {
    pub(crate) store: Store,
    pub(crate) http_client: HttpClient,
    pub(crate) metrics: Arc<Metrics>,
    pub(crate) picks: Arc<Picks>,
}

impl Gateway {
    /// A gateway that records into `metrics`, which the caller
    /// registers with the scrape registry. Starts the router, so call
    /// it inside a Tokio runtime.
    ///
    /// # Errors
    /// Returns `RuntimeError::Router` when the router can't start.
    pub fn new(
        store: Store,
        metrics: Arc<Metrics>,
        picks: PickRuntime,
    ) -> Result<Self, RuntimeError> {
        let cancel = CancellationToken::new();
        let picked = pick::start(store.fleet(), picks, cancel.clone())?;
        Ok(Self {
            store,
            http_client: HttpClient::default(),
            metrics,
            picked: Arc::new(picked),
            _stop_router: cancel.drop_guard(),
        })
    }

    /// Accepts on `listener` until `drain` fires.
    ///
    /// Every accepted connection watches `drain` and closes gracefully
    /// when it fires, with `Connection: close` on HTTP/1 and GOAWAY on
    /// HTTP/2, after its in-flight work. The caller owns the barrier:
    /// after this returns, `Signal::drain` resolves once every
    /// connection has finished.
    pub async fn run(self, listener: TcpListener, drain: drain::Watch) {
        let ctx = ProxyCtx {
            store: self.store.clone(),
            http_client: self.http_client.clone(),
            metrics: Arc::clone(&self.metrics),
            picks: Arc::clone(&self.picked),
        };
        let mut stop = pin!(drain.clone().signaled());
        tokio::select! {
            biased;
            _release = &mut stop => {}
            () = accept::run(ctx, listener, drain) => {}
        }
    }
}

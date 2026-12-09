//! The `GatewayBackend` watch, which fills the [`GatewayBackendStore`] that
//! the config stream reads.
//!
//! As in [`super::store`], watch events are bare wakeups and the index is
//! built again from the reflector's store on each one. No index is published
//! until the watch has listed. A CRD that is not installed counts as listed
//! and empty, so the gateway's CRD chart stays optional.

use std::sync::Arc;

use futures::StreamExt as _;
use kinference_policy::crd::GatewayBackend;
use kinference_policy::gateway_backends::{GatewayBackendIndex, GatewayBackendStore};
use kube::runtime::WatchStreamExt;
use kube::runtime::reflector;
use kube::runtime::watcher;
use tokio_util::sync::CancellationToken;

use super::store::{Step, step};
use crate::api::ApiServer;

pub struct GatewayBackendWatcher<A: ApiServer> {
    api: A,
    /// `None` watches every namespace.
    namespace: Option<String>,
    store: Arc<GatewayBackendStore>,
}

impl<A: ApiServer> GatewayBackendWatcher<A> {
    pub fn new(api: A, namespace: Option<String>, store: Arc<GatewayBackendStore>) -> Self {
        Self {
            api,
            namespace,
            store,
        }
    }

    /// Run until cancelled. When the stream ends, the watch is rebuilt.
    pub async fn run(self, cancel: CancellationToken) {
        const REBUILD_DELAY: std::time::Duration = std::time::Duration::from_secs(2);
        loop {
            self.run_once(&cancel).await;
            tokio::select! {
                () = cancel.cancelled() => return,
                () = tokio::time::sleep(REBUILD_DELAY) => {}
            }
        }
    }

    /// One generation of the watch. Returns when cancelled or when the
    /// stream ends. Until the watch has listed again, the store keeps the
    /// index of the previous generation.
    async fn run_once(&self, cancel: &CancellationToken) {
        let (objects, writer) = reflector::store::<GatewayBackend>();
        let watch = self
            .api
            .watch::<GatewayBackend>(self.namespace.as_deref(), watcher::Config::default());
        let events = reflector::reflector(writer, watch).default_backoff();
        tokio::pin!(events);
        tracing::info!(namespace = ?self.namespace, "watching gateway backends");

        let mut listed = false;
        let mut failing = false;
        loop {
            let event = tokio::select! {
                () = cancel.cancelled() => return,
                next = events.next() => match next {
                    Some(next) => next,
                    None => return,
                },
            };
            match step(event.map(Some), "GatewayBackend", &mut failing) {
                Step::Listed => listed = true,
                Step::Absent => {
                    // The watcher retries the list, and each retry lands here.
                    if listed {
                        continue;
                    }
                    tracing::warn!(
                        kind = "GatewayBackend",
                        "CRD not installed; treating it as empty"
                    );
                    listed = true;
                }
                Step::Changed => {}
                Step::Ignore => continue,
                Step::Ended => return,
            }
            if listed {
                self.store
                    .publish(Arc::new(GatewayBackendIndex::build(&objects.state())));
            }
        }
    }
}

#[cfg(test)]
mod tests;

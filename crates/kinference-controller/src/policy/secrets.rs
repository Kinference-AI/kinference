//! The Secret watch, which fills the [`SecretStore`] that the config stream
//! and the status writer read.
//!
//! One reflector for each watched namespace. As in [`super::store`], watch
//! events are bare wakeups and the index is built again from the stores on
//! each one. No index is published until every namespace has listed, so a
//! namespace that the ServiceAccount can't read holds the store unlisted.

use std::sync::Arc;

use futures::StreamExt as _;
use k8s_openapi::api::core::v1::Secret;
use kinference_resources::secrets::{SecretIndex, SecretStore};
use kube::runtime::WatchStreamExt;
use kube::runtime::reflector;
use kube::runtime::watcher;
use tokio_util::sync::CancellationToken;

use super::store::{Step, step};
use crate::api::ApiServer;

pub struct SecretWatcher<A: ApiServer> {
    api: A,
    namespaces: Vec<String>,
    store: Arc<SecretStore>,
}

impl<A: ApiServer> SecretWatcher<A> {
    pub fn new(api: A, namespaces: Vec<String>, store: Arc<SecretStore>) -> Self {
        Self {
            api,
            namespaces,
            store,
        }
    }

    /// Run until cancelled. When any stream ends, every watch is rebuilt.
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

    /// One generation of the watches. Returns when cancelled or when any
    /// stream ends. Until every namespace has listed again, the store keeps
    /// the index of the previous generation.
    async fn run_once(&self, cancel: &CancellationToken) {
        let mut stores = Vec::with_capacity(self.namespaces.len());
        let mut streams = Vec::with_capacity(self.namespaces.len());
        for (i, namespace) in self.namespaces.iter().enumerate() {
            let (store, writer) = reflector::store::<Secret>();
            let watch = self
                .api
                .watch::<Secret>(Some(namespace), watcher::Config::default());
            let events = reflector::reflector(writer, watch)
                .default_backoff()
                .map(move |event| (i, event));
            streams.push(events.boxed());
            stores.push(store);
        }
        let mut events = futures::stream::select_all(streams);
        tracing::info!(namespaces = ?self.namespaces, "watching secrets");

        let mut listed = vec![false; stores.len()];
        // Per namespace, whether the current run of watcher errors has been
        // logged.
        let mut failing = vec![false; stores.len()];
        loop {
            let (i, event) = tokio::select! {
                () = cancel.cancelled() => return,
                next = events.next() => match next {
                    Some(next) => next,
                    None => return,
                },
            };
            match step(event.map(Some), "Secret", &mut failing[i]) {
                Step::Listed => listed[i] = true,
                Step::Changed => {}
                // The core API always serves Secrets, so a 404 is an error
                // like any other.
                Step::Absent | Step::Ignore => continue,
                Step::Ended => return,
            }
            if !listed.iter().all(|&l| l) {
                continue;
            }
            let secrets: Vec<Arc<Secret>> =
                stores.iter().flat_map(reflector::Store::state).collect();
            self.store.publish(Arc::new(SecretIndex::build(&secrets)));
        }
    }
}

#[cfg(test)]
mod tests;

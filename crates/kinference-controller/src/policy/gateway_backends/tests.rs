use std::time::Duration;

use kinference_policy::crd::GatewayBackendSpec;
use kube::api::ObjectMeta;

use super::*;
use crate::api::recorded::Recorded;

fn backend(namespace: &str, name: &str) -> GatewayBackend {
    GatewayBackend {
        metadata: ObjectMeta {
            namespace: Some(namespace.to_string()),
            name: Some(name.to_string()),
            ..Default::default()
        },
        spec: GatewayBackendSpec {
            base_url: Some("https://api.example.com".to_string()),
            ..Default::default()
        },
    }
}

/// Runs a watcher over `namespace` and returns its store.
fn watch(api: Recorded, namespace: Option<&str>) -> (Arc<GatewayBackendStore>, CancellationToken) {
    let store = GatewayBackendStore::new();
    let cancel = CancellationToken::new();
    let watcher = GatewayBackendWatcher::new(api, namespace.map(str::to_string), store.clone());
    tokio::spawn({
        let cancel = cancel.clone();
        async move { watcher.run(cancel).await }
    });
    (store, cancel)
}

async fn listed(store: &GatewayBackendStore) {
    let mut changed = store.subscribe();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !store.snapshot().listed() {
            changed.changed().await.unwrap();
        }
    })
    .await
    .expect("the store lists");
}

#[tokio::test]
async fn publishes_the_objects_of_every_namespace() {
    let api = Recorded::default().with([backend("prod", "openai"), backend("edge", "anthropic")]);
    let (store, cancel) = watch(api, None);
    listed(&store).await;

    let index = store.snapshot();
    let openai = index.get("prod", "openai").expect("prod/openai");
    assert_eq!(
        openai.spec.base_url.as_deref(),
        Some("https://api.example.com")
    );
    assert!(index.get("edge", "anthropic").is_some());
    cancel.cancel();
}

#[tokio::test]
async fn publishes_the_objects_of_the_watched_namespace_only() {
    let api = Recorded::default().with([backend("prod", "openai"), backend("edge", "anthropic")]);
    let (store, cancel) = watch(api, Some("prod"));
    listed(&store).await;

    let index = store.snapshot();
    assert!(index.get("prod", "openai").is_some());
    assert!(index.get("edge", "anthropic").is_none());
    cancel.cancel();
}

#[tokio::test]
async fn a_crd_that_is_not_installed_lists_as_empty() {
    let api = Recorded::default().without::<GatewayBackend>();
    let (store, cancel) = watch(api, None);
    listed(&store).await;
    assert!(store.snapshot().get("prod", "openai").is_none());
    cancel.cancel();
}

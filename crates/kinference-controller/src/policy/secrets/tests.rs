use std::time::Duration;

use k8s_openapi::ByteString;
use kube::api::ObjectMeta;

use super::*;
use crate::api::recorded::Recorded;

fn secret(namespace: &str, name: &str) -> Secret {
    Secret {
        metadata: ObjectMeta {
            namespace: Some(namespace.to_string()),
            name: Some(name.to_string()),
            ..Default::default()
        },
        data: Some([("tls.crt".to_string(), ByteString(b"chain".to_vec()))].into()),
        ..Default::default()
    }
}

/// Runs a watcher over `namespaces` and returns its store.
fn watch(api: Recorded, namespaces: &[&str]) -> (Arc<SecretStore>, CancellationToken) {
    let store = SecretStore::new();
    let cancel = CancellationToken::new();
    let namespaces = namespaces.iter().map(|ns| (*ns).to_string()).collect();
    let watcher = SecretWatcher::new(api, namespaces, store.clone());
    tokio::spawn({
        let cancel = cancel.clone();
        async move { watcher.run(cancel).await }
    });
    (store, cancel)
}

async fn listed(store: &SecretStore) {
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
async fn publishes_the_secrets_of_the_watched_namespaces_only() {
    let api = Recorded::default().with([
        secret("edge", "llm-cert"),
        secret("prod", "llm-cert"),
        secret("other", "llm-cert"),
    ]);
    let (store, cancel) = watch(api, &["edge", "prod"]);
    listed(&store).await;

    let index = store.snapshot();
    for namespace in ["edge", "prod"] {
        let data = index.get(namespace, "llm-cert").expect(namespace);
        assert_eq!(data.get("tls.crt"), Some(b"chain".as_slice()));
    }
    assert!(index.get("other", "llm-cert").is_none());
    cancel.cancel();
}

#[tokio::test]
async fn a_namespace_without_a_secret_still_lists() {
    let (store, cancel) = watch(Recorded::default(), &["edge"]);
    listed(&store).await;
    assert!(store.snapshot().get("edge", "llm-cert").is_none());
    cancel.cancel();
}

#[tokio::test]
async fn a_watch_that_fails_its_list_publishes_nothing() {
    let api = Recorded::default().without::<Secret>();
    let (store, cancel) = watch(api, &["edge"]);
    // The recorded watch fails once and then stays silent.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!store.snapshot().listed());
    cancel.cancel();
}

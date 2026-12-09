use kube::core::ObjectMeta;

use super::*;
use crate::crd::GatewayBackendSpec;

fn backend(namespace: &str, name: &str, base_url: &str) -> Arc<GatewayBackend> {
    Arc::new(GatewayBackend {
        metadata: ObjectMeta {
            namespace: Some(namespace.to_string()),
            name: Some(name.to_string()),
            ..Default::default()
        },
        spec: GatewayBackendSpec {
            base_url: Some(base_url.to_string()),
            ..Default::default()
        },
    })
}

#[test]
fn build_keeps_each_object_by_namespace_and_name() {
    let index = GatewayBackendIndex::build(&[
        backend("prod", "openai", "https://api.openai.com"),
        backend("edge", "openai", "https://other.example.com"),
    ]);
    assert!(index.listed());
    assert_eq!(
        index
            .get("prod", "openai")
            .unwrap()
            .spec
            .base_url
            .as_deref(),
        Some("https://api.openai.com"),
    );
    assert_eq!(
        index
            .get("edge", "openai")
            .unwrap()
            .spec
            .base_url
            .as_deref(),
        Some("https://other.example.com"),
    );
    assert!(index.get("prod", "anthropic").is_none());
}

#[test]
fn the_default_index_is_unlisted_and_the_empty_one_is_listed() {
    assert!(!GatewayBackendIndex::default().listed());
    assert!(GatewayBackendIndex::listed_empty().listed());
}

/// A publish wakes a subscriber, which then reads the new index.
#[test]
fn publish_wakes_a_subscriber() {
    let store = GatewayBackendStore::new();
    let changed = store.subscribe();
    assert!(!changed.has_changed().unwrap());
    assert!(!store.snapshot().listed());

    store.publish(Arc::new(GatewayBackendIndex::listed_empty()));

    assert!(changed.has_changed().unwrap());
    assert!(store.snapshot().listed());
}

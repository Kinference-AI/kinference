use super::*;

/// A publish wakes a subscriber, which then reads the new snapshot.
#[test]
fn publish_wakes_a_subscriber() {
    let store = PolicyStore::new();
    let changed = store.subscribe();
    assert!(!changed.has_changed().unwrap());
    assert!(!store.snapshot().listed());

    store.publish(Arc::new(PolicyIndex::listed_empty()));

    assert!(changed.has_changed().unwrap());
    assert!(store.snapshot().listed());
}

use k8s_openapi::ByteString;
use kube::core::ObjectMeta;

use super::*;

fn secret(namespace: &str, name: &str, data: &[(&str, &str)]) -> Arc<Secret> {
    Arc::new(Secret {
        metadata: ObjectMeta {
            namespace: Some(namespace.to_string()),
            name: Some(name.to_string()),
            ..Default::default()
        },
        data: Some(
            data.iter()
                .map(|(k, v)| ((*k).to_string(), ByteString(v.as_bytes().to_vec())))
                .collect(),
        ),
        ..Default::default()
    })
}

#[test]
fn build_keeps_each_secrets_data_by_namespace_and_name() {
    let index = SecretIndex::build(&[
        secret("edge", "cert", &[("tls.crt", "chain"), ("tls.key", "key")]),
        secret("prod", "cert", &[("tls.crt", "other")]),
    ]);
    assert!(index.listed());
    let cert = index.get("edge", "cert").unwrap();
    assert_eq!(cert.get("tls.crt"), Some(b"chain".as_slice()));
    assert_eq!(cert.get("tls.key"), Some(b"key".as_slice()));
    assert_eq!(cert.get("ca.crt"), None);
    assert_eq!(
        index.get("prod", "cert").unwrap().get("tls.crt"),
        Some(b"other".as_slice()),
    );
    assert!(index.get("edge", "other").is_none());
}

#[test]
fn the_default_index_is_unlisted_and_the_empty_one_is_listed() {
    assert!(!SecretIndex::default().listed());
    assert!(SecretIndex::listed_empty().listed());
}

#[test]
fn debug_prints_the_keys_without_the_values() {
    let index = SecretIndex::build(&[secret("edge", "cert", &[("tls.key", "hunter2")])]);
    let printed = format!("{index:?}");
    assert!(printed.contains("tls.key"), "{printed}");
    assert!(!printed.contains("hunter2"), "{printed}");
    // The bytes of the value, as `Vec<u8>` prints them.
    assert!(!printed.contains("104"), "{printed}");
}

/// A publish wakes a subscriber, which then reads the new index.
#[test]
fn publish_wakes_a_subscriber() {
    let store = SecretStore::new();
    let changed = store.subscribe();
    assert!(!changed.has_changed().unwrap());
    assert!(!store.snapshot().listed());

    store.publish(Arc::new(SecretIndex::listed_empty()));

    assert!(changed.has_changed().unwrap());
    assert!(store.snapshot().listed());
}

fn data(entries: &[(&str, &[u8])]) -> SecretData {
    entries.iter().map(|(k, v)| (*k, *v)).collect()
}

#[test]
fn certificate_gives_the_chain_and_the_key() {
    let secret = data(&[("tls.crt", b"chain"), ("tls.key", b"key"), ("other", b"x")]);
    assert_eq!(
        secret.certificate(),
        Some((b"chain".as_slice(), b"key".as_slice()))
    );
}

#[test]
fn certificate_gives_an_empty_key_for_an_absent_key() {
    let secret = data(&[("tls.crt", b"chain")]);
    assert_eq!(
        secret.certificate(),
        Some((b"chain".as_slice(), b"".as_slice()))
    );
}

#[test]
fn certificate_is_none_without_a_usable_chain_or_with_an_unusable_key() {
    for secret in [
        data(&[]),
        data(&[("tls.key", b"key")]),
        data(&[("tls.crt", b"")]),
        data(&[("tls.crt", b"\xff")]),
        data(&[("tls.crt", b"chain"), ("tls.key", b"\xff")]),
    ] {
        assert_eq!(secret.certificate(), None, "{secret:?}");
    }
}

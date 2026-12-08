use super::*;

fn upsert_bind(name: &str, port: u32) -> pb::BindUpsert {
    pb::BindUpsert {
        name: name.into(),
        address: "0.0.0.0".into(),
        port,
        bind_protocol: pb::BindProtocol::Http as i32,
    }
}

fn upsert_secret(namespace: &str, name: &str, cert_pem: &str) -> pb::SecretUpsert {
    pb::SecretUpsert {
        namespace: namespace.into(),
        name: name.into(),
        r#type: pb::SecretType::Tls as i32,
        data: HashMap::from([
            ("tls.crt".to_string(), cert_pem.as_bytes().to_vec()),
            ("tls.key".to_string(), b"key".to_vec()),
        ]),
    }
}

#[test]
fn identical_snapshots_return_none() {
    let mut s = Snapshot::default();
    s.binds.insert(BindKey::new("a"), upsert_bind("a", 80));
    assert!(diff(&s, &s).is_none());
}

#[test]
fn add_yields_upsert_only() {
    let prev = Snapshot::default();
    let mut next = Snapshot::default();
    next.binds.insert(BindKey::new("a"), upsert_bind("a", 80));
    let batch = diff(&prev, &next).expect("diff");
    assert_eq!(batch.upserts.len(), 1);
    assert!(batch.removes.is_empty(), "{:?}", batch.removes);
    assert!(!batch.sync_complete);
}

#[test]
fn delete_yields_remove_only() {
    let mut prev = Snapshot::default();
    prev.binds.insert(BindKey::new("a"), upsert_bind("a", 80));
    let next = Snapshot::default();
    let batch = diff(&prev, &next).expect("diff");
    assert!(batch.upserts.is_empty(), "{:?}", batch.upserts);
    assert_eq!(batch.removes.len(), 1);
}

#[test]
fn value_change_yields_upsert() {
    let mut prev = Snapshot::default();
    prev.binds.insert(BindKey::new("a"), upsert_bind("a", 80));
    let mut next = Snapshot::default();
    next.binds.insert(BindKey::new("a"), upsert_bind("a", 81));
    let batch = diff(&prev, &next).expect("diff");
    assert_eq!(batch.upserts.len(), 1);
    assert!(batch.removes.is_empty(), "{:?}", batch.removes);
}

#[test]
fn mixed_diff_has_both_upserts_and_removes() {
    let mut prev = Snapshot::default();
    prev.binds.insert(BindKey::new("a"), upsert_bind("a", 80));
    prev.binds.insert(BindKey::new("b"), upsert_bind("b", 81));
    let mut next = Snapshot::default();
    next.binds.insert(BindKey::new("a"), upsert_bind("a", 80));
    next.binds.insert(BindKey::new("c"), upsert_bind("c", 82));
    let batch = diff(&prev, &next).expect("diff");
    // b removed, c added.
    assert_eq!(batch.upserts.len(), 1);
    assert_eq!(batch.removes.len(), 1);
}

fn upsert_extension(ns: &str, name: &str, class: &str) -> pb::ExtensionUpsert {
    pb::ExtensionUpsert {
        namespace: ns.into(),
        name: name.into(),
        class: class.into(),
        failure_mode: pb::FailureMode::Closed as i32,
        limits: None,
        config_yaml: String::new(),
    }
}

#[test]
fn extension_change_yields_upsert_and_delete_yields_namespaced_remove() {
    let mut prev = Snapshot::default();
    prev.extensions.insert(
        ExtensionKey::new("apps", "picker"),
        upsert_extension("apps", "picker", "a"),
    );
    let mut next = Snapshot::default();
    next.extensions.insert(
        ExtensionKey::new("apps", "picker"),
        upsert_extension("apps", "picker", "b"),
    );
    let batch = diff(&prev, &next).expect("diff");
    assert!(matches!(
        batch.upserts[0].body,
        Some(pb::upsert::Body::Extension(_))
    ));

    let batch = diff(&next, &Snapshot::default()).expect("diff");
    match &batch.removes[0].key {
        Some(pb::remove::Key::Extension(k)) => {
            assert_eq!(k.namespace, "apps");
            assert_eq!(k.name, "picker");
        }
        other => panic!("expected extension remove, got {other:?}"),
    }
}

#[test]
fn secret_add_yields_secret_upsert() {
    let prev = Snapshot::default();
    let mut next = Snapshot::default();
    next.secrets.insert(
        SecretKey::new("apps", "tls"),
        upsert_secret("apps", "tls", "cert"),
    );
    let batch = diff(&prev, &next).expect("diff");
    assert_eq!(batch.upserts.len(), 1);
    assert!(batch.removes.is_empty(), "{:?}", batch.removes);
    assert!(matches!(
        batch.upserts[0].body,
        Some(pb::upsert::Body::Secret(_))
    ));
}

#[test]
fn secret_delete_yields_namespaced_remove() {
    let mut prev = Snapshot::default();
    prev.secrets.insert(
        SecretKey::new("apps", "tls"),
        upsert_secret("apps", "tls", "cert"),
    );
    let next = Snapshot::default();
    let batch = diff(&prev, &next).expect("diff");
    assert!(batch.upserts.is_empty(), "{:?}", batch.upserts);
    assert_eq!(batch.removes.len(), 1);
    match &batch.removes[0].key {
        Some(pb::remove::Key::Secret(k)) => {
            assert_eq!(k.namespace, "apps");
            assert_eq!(k.name, "tls");
        }
        other => panic!("expected secret remove, got {other:?}"),
    }
}

#[test]
fn secret_value_change_yields_upsert() {
    let mut prev = Snapshot::default();
    prev.secrets.insert(
        SecretKey::new("apps", "tls"),
        upsert_secret("apps", "tls", "old"),
    );
    let mut next = Snapshot::default();
    next.secrets.insert(
        SecretKey::new("apps", "tls"),
        upsert_secret("apps", "tls", "new"),
    );
    let batch = diff(&prev, &next).expect("diff");
    assert_eq!(batch.upserts.len(), 1);
    assert!(batch.removes.is_empty(), "{:?}", batch.removes);
}

#[test]
fn parse_gateway_id_accepts_namespace_and_name() {
    let id = parse_gateway_id("demo/api").unwrap();
    assert_eq!(id, ("demo".to_string(), "api".to_string()));
}

#[test]
fn parse_gateway_id_rejects_a_missing_or_empty_part() {
    for bad in ["nope", "/api", "demo/"] {
        assert_eq!(
            parse_gateway_id(bad),
            Err(Error::GatewayName(bad.to_string())),
        );
    }
}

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

fn worker(id: u64, block_size: Option<u32>) -> pb::WorkerUpsert {
    pb::WorkerUpsert {
        worker_id: id,
        worker_set: Some(pb::WorkerSetKey {
            namespace: Some("prod".into()),
            name: "a".into(),
        }),
        block_size,
        ..Default::default()
    }
}

/// A snapshot with one resource of each fleet kind.
fn fleet_snapshot() -> Snapshot {
    let mut s = Snapshot::default();
    s.worker_sets.insert(
        PoolKey::namespaced("prod", "a"),
        pb::WorkerSetUpsert::default(),
    );
    s.workers.insert(1, worker(1, None));
    s.inference_pools.insert(
        InferencePoolKey::new("prod", "chat"),
        pb::InferencePoolUpsert::default(),
    );
    s.pick_settings = Some(pb::PickSettingsUpsert::default());
    s
}

#[test]
fn a_new_block_size_yields_one_worker_upsert() {
    let prev = fleet_snapshot();
    let mut next = prev.clone();
    next.workers.insert(1, worker(1, Some(32)));

    let batch = diff(&prev, &next).expect("diff");
    assert!(batch.removes.is_empty(), "{:?}", batch.removes);
    let [
        pb::Upsert {
            body: Some(pb::upsert::Body::Worker(w)),
        },
    ] = batch.upserts.as_slice()
    else {
        panic!("one worker upsert: {:?}", batch.upserts);
    };
    assert_eq!(w.block_size, Some(32));
}

#[test]
fn each_fleet_kind_yields_an_upsert_and_a_remove() {
    let s = fleet_snapshot();

    assert_eq!(s.upserts().len(), 4);
    let added = diff(&Snapshot::default(), &s).expect("diff");
    assert_eq!(added.upserts.len(), 4);
    assert!(added.removes.is_empty());

    let gone = diff(&s, &Snapshot::default()).expect("diff");
    assert!(gone.upserts.is_empty());
    let mut kinds: Vec<&str> = gone
        .removes
        .iter()
        .map(|r| match r.key.as_ref().unwrap() {
            pb::remove::Key::WorkerSet(k) => {
                assert_eq!(k.namespace.as_deref(), Some("prod"));
                "worker_set"
            }
            pb::remove::Key::Worker(k) => {
                assert_eq!(k.worker_id, 1);
                "worker"
            }
            pb::remove::Key::InferencePool(k) => {
                assert_eq!((k.namespace.as_str(), k.name.as_str()), ("prod", "chat"));
                "inference_pool"
            }
            pb::remove::Key::PickSettings(_) => "pick_settings",
            other => panic!("unexpected remove: {other:?}"),
        })
        .collect();
    kinds.sort_unstable();
    assert_eq!(
        kinds,
        ["inference_pool", "pick_settings", "worker", "worker_set"]
    );
}

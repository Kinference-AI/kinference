//! Protobuf and tonic-generated types for the gateway control-plane
//! protocol. Imported by `kinference-configstream` (server side) and
//! `gateway-cp-client` (data plane side).
//!
//! The generated module corresponds to the `gateway.controlplane.v1`
//! proto package and is re-exported as the `v1` module.

pub mod v1 {
    #![allow(clippy::pedantic, clippy::nursery, clippy::all, missing_docs)]
    tonic::include_proto!("gateway.controlplane.v1");
}

#[cfg(test)]
mod tests {
    use super::v1;

    // Sanity test: construct every message variant. Catches proto
    // breakage at unit-test time rather than at first integration.

    #[test]
    fn hello_constructs() {
        let _ = v1::Hello {
            client_id: "demo/api-gateway".into(),
        };
    }

    #[test]
    fn config_request_hello_oneof_constructs() {
        let _ = v1::ConfigRequest {
            kind: Some(v1::config_request::Kind::Hello(v1::Hello {
                client_id: "demo/api-gateway".into(),
            })),
        };
    }

    #[test]
    fn config_update_with_upserts_and_removes_constructs() {
        let secret_upsert = v1::SecretUpsert {
            namespace: "demo".into(),
            name: "vendor-key".into(),
            r#type: v1::SecretType::Opaque as i32,
            data: std::collections::HashMap::from([("token".to_string(), b"sk".to_vec())]),
        };
        let upserts = vec![v1::Upsert {
            body: Some(v1::upsert::Body::Secret(secret_upsert)),
        }];
        let removes = vec![v1::Remove {
            key: Some(v1::remove::Key::Secret(v1::SecretKey {
                namespace: "demo".into(),
                name: "vendor-key".into(),
            })),
        }];

        let update = v1::ConfigUpdate {
            upserts,
            removes,
            sync_complete: true,
            block_batches: Vec::new(),
        };

        assert_eq!(update.upserts.len(), 1);
        assert_eq!(update.removes.len(), 1);
        assert!(update.sync_complete);
    }

    /// The field number of a message's first tag.
    fn first_field(msg: &impl prost::Message) -> u8 {
        msg.encode_to_vec()[0] >> 3
    }

    /// Each kind of `Upsert` and `Remove` has its number on the wire.
    #[test]
    fn upsert_and_remove_kinds_have_their_field_numbers() {
        use v1::remove::Key;
        use v1::upsert::Body;

        let upserts = [
            (Body::Secret(v1::SecretUpsert::default()), 1),
            (Body::InferencePool(v1::InferencePoolUpsert::default()), 2),
            (Body::WorkerSet(v1::WorkerSetUpsert::default()), 3),
            (Body::Worker(v1::WorkerUpsert::default()), 4),
            (Body::WorkerLoad(v1::WorkerLoadUpsert::default()), 5),
        ];
        for (body, number) in upserts {
            let upsert = v1::Upsert { body: Some(body) };
            assert_eq!(first_field(&upsert), number, "{upsert:?}");
        }

        let removes = [
            (Key::Secret(v1::SecretKey::default()), 1),
            (Key::InferencePool(v1::InferencePoolKey::default()), 2),
            (Key::WorkerSet(v1::WorkerSetKey::default()), 3),
            (Key::Worker(v1::WorkerKey::default()), 4),
        ];
        for (key, number) in removes {
            let remove = v1::Remove { key: Some(key) };
            assert_eq!(first_field(&remove), number, "{remove:?}");
        }
    }

    #[test]
    fn fleet_kinds_construct() {
        let set = v1::WorkerSetKey {
            namespace: Some("demo".into()),
            name: "h100".into(),
        };
        let upserts = [
            v1::upsert::Body::InferencePool(v1::InferencePoolUpsert {
                key: Some(v1::InferencePoolKey {
                    namespace: "demo".into(),
                    name: "chat".into(),
                }),
                resource_version: "1".into(),
                destinations: vec![v1::Destination {
                    kind: Some(v1::destination::Kind::WorkerSet(set.clone())),
                }],
                policy: Some(v1::inference_pool_upsert::Policy::ServeAsAsked(
                    "<implicit>".into(),
                )),
            }),
            v1::upsert::Body::WorkerSet(v1::WorkerSetUpsert {
                key: Some(set.clone()),
                predictor: Some(v1::Predictor::default()),
                picker: Some(v1::Picker::default()),
                tokenize_mode: v1::TokenizeMode::Render as i32,
                ..Default::default()
            }),
            v1::upsert::Body::Worker(v1::WorkerUpsert {
                worker_id: 7,
                worker_set: Some(set.clone()),
                ..Default::default()
            }),
        ];
        let removes = [
            v1::remove::Key::InferencePool(v1::InferencePoolKey::default()),
            v1::remove::Key::WorkerSet(set),
            v1::remove::Key::Worker(v1::WorkerKey { worker_id: 7 }),
        ];
        assert_eq!(upserts.len(), removes.len());
    }

    #[test]
    fn worker_load_constructs() {
        let load = v1::upsert::Body::WorkerLoad(v1::WorkerLoadUpsert {
            worker_id: 7,
            waiting: 2,
            running: 3,
            swapped: 0,
            kv_cache_usage: 0.5,
            waiting_mean: 1.5,
            kv_cache_usage_mean: 0.4,
            completion_rate_per_sec: 0.2,
            age_ms: 120,
        });
        assert!(matches!(load, v1::upsert::Body::WorkerLoad(l) if l.worker_id == 7));
    }

    #[test]
    fn block_batch_constructs() {
        let event = |seq, kind| v1::BlockEvent {
            seq,
            dp_rank: 0,
            kind: Some(kind),
        };
        let batch = v1::BlockBatch {
            worker_id: 7,
            events: vec![
                event(
                    1,
                    v1::block_event::Kind::Stored(v1::BlocksStored {
                        parent_hash: None,
                        start_position: Some(0),
                        blocks: vec![v1::StoredBlock {
                            block_hash: 11,
                            tokens_hash: 12,
                        }],
                    }),
                ),
                event(
                    2,
                    v1::block_event::Kind::Removed(v1::BlocksRemoved {
                        block_hashes: vec![11],
                    }),
                ),
                event(3, v1::block_event::Kind::Cleared(v1::BlocksCleared {})),
            ],
            dump: false,
            dump_end_seq: None,
        };
        assert_eq!(batch.events.len(), 3);
    }

    #[test]
    fn empty_sync_complete_constructs() {
        let update = v1::ConfigUpdate {
            upserts: vec![],
            removes: vec![],
            sync_complete: true,
            block_batches: Vec::new(),
        };
        assert!(update.sync_complete);
        assert!(update.upserts.is_empty(), "{:?}", update.upserts);
        assert!(update.removes.is_empty(), "{:?}", update.removes);
    }
}

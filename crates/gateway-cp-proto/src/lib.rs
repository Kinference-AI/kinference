//! Protobuf and tonic-generated types for the gateway control-plane
//! protocol. Imported by `gateway-cp` (server side) and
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
    fn path_match_kind_variants_construct() {
        let _ = v1::PathMatch {
            kind: v1::PathMatchKind::PathPrefix as i32,
            value: "/".into(),
        };
        let _ = v1::PathMatch {
            kind: v1::PathMatchKind::Exact as i32,
            value: "/healthz".into(),
        };
    }

    #[test]
    #[allow(clippy::too_many_lines)] // sanity test that constructs every variant
    fn config_update_with_upserts_and_removes_constructs() {
        let extension_upsert = v1::ExtensionUpsert {
            namespace: "inference".into(),
            name: "picker".into(),
            class: "kinference_selector".into(),
            failure_mode: v1::FailureMode::Closed as i32,
            limits: Some(v1::ExtensionLimits {
                request_body: v1::RequestBodyLimit::Stream as i32,
                max_buffer_bytes: 1_048_576,
            }),
            config_yaml: "service: kinference.svc:50051".into(),
        };
        let _ = v1::Upsert {
            body: Some(v1::upsert::Body::Extension(extension_upsert)),
        };
        let _ = v1::Remove {
            key: Some(v1::remove::Key::Extension(v1::ExtensionKey {
                namespace: "inference".into(),
                name: "picker".into(),
            })),
        };
        let _ = v1::HttpFilter {
            kind: Some(v1::http_filter::Kind::ExtensionRef(v1::ExtensionRef {
                name: "picker".into(),
                namespace: "inference".into(),
            })),
        };

        let bind_upsert = v1::BindUpsert {
            name: "demo/api-gw/http".into(),
            address: "0.0.0.0".into(),
            port: 80,
            bind_protocol: v1::BindProtocol::Http as i32,
        };
        let listener_upsert = v1::ListenerUpsert {
            key: Some(v1::ListenerKey {
                bind: "demo/api-gw/http".into(),
                name: "demo/api-gw/http".into(),
            }),
            hostname: "app.example.com".into(),
            has_hostname: true,
            tls: None,
        };
        let route_upsert = v1::HttpRouteUpsert {
            key: Some(v1::RouteKey {
                bind: "demo/api-gw/http".into(),
                listener: "demo/api-gw/http".into(),
                name: "demo/app-route/rule0".into(),
            }),
            matches: vec![v1::HttpMatch {
                host: String::new(),
                has_host: false,
                path: Some(v1::PathMatch {
                    kind: v1::PathMatchKind::PathPrefix as i32,
                    value: "/api".into(),
                }),
                method: v1::HttpMethod::Unspecified as i32,
                header_matches: vec![],
                query_param_matches: vec![],
            }],
            backend_refs: vec![v1::BackendRef {
                name: "demo/api-svc:8080".into(),
                weight: 1,
                origin: Some(v1::BackendOrigin {
                    group: String::new(),
                    kind: "Service".into(),
                    namespace: "demo".into(),
                    name: "api-svc".into(),
                }),
            }],
            filters: vec![v1::HttpFilter {
                kind: Some(v1::http_filter::Kind::ExtensionRef(v1::ExtensionRef {
                    name: "add-gateway-header".into(),
                    namespace: "demo".into(),
                })),
            }],
            inference_pool: None,
        };
        let backend_upsert = v1::BackendUpsert {
            name: "demo/api-svc:8080".into(),
            kind: Some(v1::backend_upsert::Kind::EndpointSet(v1::EndpointSet {
                endpoints: vec![v1::Endpoint {
                    name: "demo/api-svc".into(),
                    address: "10.96.0.42".into(),
                    port: 8080,
                }],
                protocol: v1::BackendProtocol::Http1 as i32,
            })),
        };

        let upserts = vec![
            v1::Upsert {
                body: Some(v1::upsert::Body::Bind(bind_upsert)),
            },
            v1::Upsert {
                body: Some(v1::upsert::Body::Listener(listener_upsert)),
            },
            v1::Upsert {
                body: Some(v1::upsert::Body::HttpRoute(route_upsert)),
            },
            v1::Upsert {
                body: Some(v1::upsert::Body::Backend(backend_upsert)),
            },
        ];

        let removes = vec![
            v1::Remove {
                key: Some(v1::remove::Key::Bind(v1::BindKey {
                    name: "demo/old-gw/http".into(),
                })),
            },
            v1::Remove {
                key: Some(v1::remove::Key::Listener(v1::ListenerKey {
                    bind: "demo/old-gw/http".into(),
                    name: "demo/old-gw/http".into(),
                })),
            },
            v1::Remove {
                key: Some(v1::remove::Key::HttpRoute(v1::RouteKey {
                    bind: "demo/old-gw/http".into(),
                    listener: "demo/old-gw/http".into(),
                    name: "demo/old-route/rule0".into(),
                })),
            },
            v1::Remove {
                key: Some(v1::remove::Key::Backend(v1::BackendKey {
                    name: "demo/old-svc:8080".into(),
                })),
            },
        ];

        let update = v1::ConfigUpdate {
            upserts,
            removes,
            sync_complete: true,
            block_batches: Vec::new(),
        };

        assert_eq!(update.upserts.len(), 4);
        assert_eq!(update.removes.len(), 4);
        assert!(update.sync_complete);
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
            v1::upsert::Body::PickSettings(v1::PickSettingsUpsert {
                tenant_label_mode: v1::TenantLabelMode::None as i32,
                ..Default::default()
            }),
        ];
        let removes = [
            v1::remove::Key::InferencePool(v1::InferencePoolKey::default()),
            v1::remove::Key::WorkerSet(set),
            v1::remove::Key::Worker(v1::WorkerKey { worker_id: 7 }),
            v1::remove::Key::PickSettings(v1::PickSettingsKey {}),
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
        // Empty initial snapshot for a Gateway that doesn't exist yet.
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

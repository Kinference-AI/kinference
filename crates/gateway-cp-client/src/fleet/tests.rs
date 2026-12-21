use gateway_config::backend::{AlpnProtocol, BackendAuth, ClientAuthMethod, TrustRoots};
use gateway_config::secret::SecretRef;
use gateway_state::Store;

use super::*;
use crate::apply::apply_update;

fn set_key(name: &str) -> pb::WorkerSetKey {
    pb::WorkerSetKey {
        namespace: Some("infra".into()),
        name: name.into(),
    }
}

fn worker_set_upsert(name: &str) -> pb::WorkerSetUpsert {
    pb::WorkerSetUpsert {
        key: Some(set_key(name)),
        name: format!("infra/{name}"),
        labels: [("tier".to_string(), "gold".to_string())].into(),
        aliases: vec![pb::ModelAlias {
            name: Some("qwen".into()),
            aliases: vec!["chat".into()],
        }],
        service_name: "vllm".into(),
        kv_events_declared: true,
        profile: "default".into(),
        // Each field gets its own value, so a swapped pair fails the test.
        predictor: Some(pb::Predictor {
            base_ms: 1.0,
            queue_ms_per_entry: 2.0,
            attention_uncached_token_ms: 3.0,
            attention_uncached_per_every_token_ms: 4.0,
            cache_pressure_penalty_ms: 5.0,
            saturated_cold_ms_per_entry: 6.0,
            cache_pressure_saturated_threshold: 7.0,
            q_running_penalty_peak_ms: 8.0,
            q_running_penalty_peak_qr: 9,
            q_running_penalty_falloff_qr: 10,
            inflight_concurrent_capacity: 11,
            forward_pass_ms: 12.0,
            expected_overlap_alpha: 13.0,
        }),
        picker: Some(pb::Picker {
            top_k_min: 1,
            top_k_fraction: 2.0,
            inflight_tracking: true,
            tie_tolerance_ms: 4.0,
            replication_threshold_pct: 5.0,
            replication_warm_target: 6,
            replication_warm_threshold_fraction: 7.0,
        }),
        tokenize_mode: pb::TokenizeMode::Local as i32,
        render_base_url: Some("http://render:8000".into()),
    }
}

fn worker_upsert(id: u64, set: &str) -> pb::WorkerUpsert {
    pb::WorkerUpsert {
        worker_id: id,
        worker_set: Some(set_key(set)),
        name: format!("infra/w-{id}"),
        score_addr: format!("10.0.0.{id}:8000"),
        http_url: Some(format!("http://10.0.0.{id}:8000/")),
        models: vec![pb::WorkerModel {
            name: "qwen".into(),
            context_length: Some(4096),
        }],
        synced: true,
        block_size: Some(32),
    }
}

fn dial() -> pb::ProviderDial {
    pb::ProviderDial {
        host: "api.anthropic.com".into(),
        port: 443,
        path_prefix: "/edge".into(),
        tls: Some(pb::BackendTls {
            ca: Some(pb::SecretKey {
                namespace: "infra".into(),
                name: "vendor-ca".into(),
            }),
            sni: String::new(),
            alpn: vec![pb::AlpnProtocol::H2 as i32],
            insecure_skip_verify: false,
        }),
        auth: Some(pb::BackendAuth {
            kind: Some(pb::backend_auth::Kind::ApiKey(pb::ApiKeyAuth {
                secret: Some(pb::SecretKey {
                    namespace: "infra".into(),
                    name: "vendor-key".into(),
                }),
                data_key: "token".into(),
                header: "x-api-key".into(),
                prefix: String::new(),
            })),
        }),
    }
}

/// The provider destination of `pool_upsert`, with `dial` in place of its
/// dial settings.
fn pool_with_dial(dial: Option<pb::ProviderDial>) -> pb::InferencePoolUpsert {
    let mut msg = pool_upsert(pb::inference_pool_upsert::Policy::ServeAsAsked(
        "<implicit>".into(),
    ));
    let Some(pb::destination::Kind::Provider(provider)) = &mut msg.destinations[1].kind else {
        panic!("the second destination is a provider");
    };
    provider.dial = dial;
    msg
}

fn pool_upsert(policy: pb::inference_pool_upsert::Policy) -> pb::InferencePoolUpsert {
    pb::InferencePoolUpsert {
        key: Some(pb::InferencePoolKey {
            namespace: "infra".into(),
            name: "chat".into(),
        }),
        resource_version: "41".into(),
        destinations: vec![
            pb::Destination {
                kind: Some(pb::destination::Kind::WorkerSet(set_key("h100"))),
            },
            pb::Destination {
                kind: Some(pb::destination::Kind::Provider(pb::ProviderDestination {
                    namespace: "infra".into(),
                    name: "claude".into(),
                    labels: Default::default(),
                    backend: Some(pb::BackendKey {
                        name: "edge/anthropic".into(),
                    }),
                    dial: Some(dial()),
                    api: pb::ApiFormat::Anthropic as i32,
                    path: Some("/v1/messages".into()),
                    models: vec![pb::ProviderModel {
                        name: Some("claude-x".into()),
                        aliases: vec!["chat".into()],
                        context_window: Some(200_000),
                    }],
                })),
            },
        ],
        policy: Some(policy),
    }
}

fn upsert(body: pb::upsert::Body) -> pb::Upsert {
    pb::Upsert { body: Some(body) }
}

fn update(upserts: Vec<pb::Upsert>, removes: Vec<pb::remove::Key>) -> pb::ConfigUpdate {
    pb::ConfigUpdate {
        upserts,
        removes: removes
            .into_iter()
            .map(|key| pb::Remove { key: Some(key) })
            .collect(),
        sync_complete: false,
        block_batches: Vec::new(),
    }
}

/// Every field of the profile lands in the field of the same name.
#[test]
fn a_worker_set_keeps_each_value_of_its_profile() {
    let set = worker_set(worker_set_upsert("h100")).unwrap();

    assert_eq!(set.spec.key, PoolKey::namespaced("infra", "h100"));
    assert_eq!(set.spec.name, "infra/h100");
    assert_eq!(set.spec.tokenize_mode, TokenizeMode::Local);
    assert_eq!(
        set.spec.render_base_url.as_deref(),
        Some("http://render:8000")
    );
    let p = &set.spec.predictor;
    assert_eq!(
        [
            p.base_ms,
            p.queue_ms_per_entry,
            p.attention_uncached_token_ms,
            p.attention_uncached_per_every_token_ms,
            p.cache_pressure_penalty_ms,
            p.saturated_cold_ms_per_entry,
            p.cache_pressure_saturated_threshold,
            p.q_running_penalty_peak_ms,
            p.forward_pass_ms,
            p.expected_overlap_alpha,
        ],
        [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 12.0, 13.0]
    );
    assert_eq!(
        [
            p.q_running_penalty_peak_qr,
            p.q_running_penalty_falloff_qr,
            p.inflight_concurrent_capacity,
        ],
        [9, 10, 11]
    );
    let k = &set.spec.picker;
    assert_eq!((k.top_k_min, k.replication_warm_target), (1, 6));
    assert!(k.inflight_tracking);
    assert_eq!(
        [
            k.top_k_fraction,
            k.tie_tolerance_ms,
            k.replication_threshold_pct,
            k.replication_warm_threshold_fraction,
        ],
        [2.0, 4.0, 5.0, 7.0]
    );
    assert_eq!(set.labels["tier"], "gold");
    assert_eq!(set.aliases[0].aliases, ["chat"]);
    assert!(set.kv_events_declared);
}

#[test]
fn a_worker_set_without_a_tokenize_mode_is_rejected() {
    let mut msg = worker_set_upsert("h100");
    msg.tokenize_mode = 0;
    assert!(matches!(
        worker_set(msg),
        Err(Error::UnsupportedEnum {
            kind: "TokenizeMode",
            ..
        })
    ));
}

/// A worker's entry is ready when the control plane says it is synced and
/// names a model.
#[test]
fn a_worker_becomes_a_registry_entry() {
    let w = worker(worker_upsert(7, "h100")).unwrap();

    assert_eq!(w.id, 7);
    assert_eq!(w.worker_set, PoolKey::namespaced("infra", "h100"));
    assert_eq!(w.entry.score_addr, "10.0.0.7:8000");
    assert_eq!(w.entry.current_models, ["qwen"]);
    assert_eq!(w.entry.block_size(), Some(32));
    assert!(w.entry.is_ready());
    assert_eq!(w.models[0].max_model_len, Some(4096));
}

/// A pool with a policy source holds the compiled policy and the source.
#[test]
fn an_inference_pool_compiles_its_policy() {
    let spec = serde_json::json!({
        "rules": [{
            "name": "r",
            "route": {"select": [{"type": "Local", "minimize": "PredictedTTFT"}]}
        }]
    });
    let pool = inference_pool(pool_upsert(pb::inference_pool_upsert::Policy::Source(
        pb::PolicySource {
            name: "fast".into(),
            spec_json: spec.to_string(),
        },
    )))
    .unwrap();

    assert_eq!(pool.key, InferencePoolKey::new("infra", "chat"));
    assert_eq!(pool.resource_version, "41");
    assert_eq!(pool.policy.name, "fast");
    assert_eq!(pool.policy.rules.len(), 1);
    assert!(pool.policy_source.is_some());
    let Destination::Provider { provider, .. } = &pool.destinations[1] else {
        panic!("the second destination is a provider");
    };
    assert_eq!(provider.backend_key, "edge/anthropic");
    assert_eq!(provider.api, ApiFormat::Anthropic);
    assert_eq!(provider.models[0].context_window, Some(200_000));
}

/// A provider destination converts its dial settings.
#[test]
fn a_provider_destination_converts_its_dial_settings() {
    let pool = inference_pool(pool_with_dial(Some(dial()))).unwrap();

    let Destination::Provider { dial, .. } = &pool.destinations[1] else {
        panic!("the second destination is a provider");
    };
    assert_eq!(dial.host, "api.anthropic.com");
    assert_eq!(dial.port, 443);
    assert_eq!(dial.path_prefix.as_deref(), Some("/edge"));
    let tls = dial.tls.as_ref().unwrap();
    assert_eq!(
        tls.ca,
        TrustRoots::Secret {
            namespace: "infra".into(),
            name: "vendor-ca".into(),
        }
    );
    assert_eq!(tls.sni, None);
    assert_eq!(tls.alpn, [AlpnProtocol::H2]);
    let Some(BackendAuth::ApiKey(key)) = &dial.auth else {
        panic!("the credential is an API key");
    };
    assert_eq!(
        key.secret_ref,
        SecretRef::new("infra", "vendor-key", "token")
    );
    assert_eq!(key.header, "x-api-key");
}

/// An OAuth2 credential converts with its token URL and its client secret.
#[test]
fn a_provider_destination_converts_an_oauth2_credential() {
    let mut msg = dial();
    msg.auth = Some(pb::BackendAuth {
        kind: Some(pb::backend_auth::Kind::Oauth2(pb::OAuth2Auth {
            token_url: "https://login.example.com/token".into(),
            client_id: "gateway".into(),
            secret: Some(pb::SecretKey {
                namespace: "infra".into(),
                name: "vendor-oauth".into(),
            }),
            data_key: "client-secret".into(),
            scopes: vec!["inference".into()],
            client_auth_method: pb::ClientAuthMethod::ClientSecretPost as i32,
        })),
    });
    let pool = inference_pool(pool_with_dial(Some(msg))).unwrap();

    let Destination::Provider { dial, .. } = &pool.destinations[1] else {
        panic!("the second destination is a provider");
    };
    let Some(BackendAuth::OAuth2(oauth)) = &dial.auth else {
        panic!("the credential is OAuth2");
    };
    assert_eq!(oauth.token_url, "https://login.example.com/token");
    assert_eq!(
        oauth.client_secret_ref,
        SecretRef::new("infra", "vendor-oauth", "client-secret")
    );
    assert_eq!(oauth.client_auth_method, ClientAuthMethod::ClientSecretPost);
}

/// A provider destination needs dial settings with a host and a port.
#[test]
fn a_provider_destination_without_usable_dial_settings_is_rejected() {
    assert!(matches!(
        inference_pool(pool_with_dial(None)),
        Err(Error::MissingField("ProviderDestination.dial"))
    ));

    let mut no_host = dial();
    no_host.host.clear();
    assert!(matches!(
        inference_pool(pool_with_dial(Some(no_host))),
        Err(Error::InvalidValue {
            field: "ProviderDial.host",
            ..
        })
    ));

    for port in [0, 65_536] {
        let mut msg = dial();
        msg.port = port;
        assert!(matches!(
            inference_pool(pool_with_dial(Some(msg))),
            Err(Error::InvalidValue {
                field: "ProviderDial.port",
                ..
            })
        ));
    }
}

#[test]
fn an_inference_pool_without_a_policy_source_serves_as_asked() {
    let pool = inference_pool(pool_upsert(
        pb::inference_pool_upsert::Policy::ServeAsAsked("<implicit>".into()),
    ))
    .unwrap();

    assert_eq!(pool.policy.name, "<implicit>");
    assert!(pool.policy.rules.is_empty());
    assert!(pool.policy_source.is_none());
}

#[test]
fn a_policy_source_that_is_not_a_spec_is_rejected() {
    let msg = pool_upsert(pb::inference_pool_upsert::Policy::Source(
        pb::PolicySource {
            name: "fast".into(),
            spec_json: "{\"rules\": 3}".into(),
        },
    ));
    assert!(matches!(
        inference_pool(msg),
        Err(Error::InvalidPolicy { .. })
    ));
}

/// One update with the three kinds fills the store's fleet state, and the
/// three removes empty it.
#[tokio::test]
async fn an_update_fills_and_empties_the_fleet_state() {
    let store = Store::new();
    let outcome = apply_update(
        &store,
        update(
            vec![
                upsert(pb::upsert::Body::WorkerSet(worker_set_upsert("h100"))),
                upsert(pb::upsert::Body::Worker(worker_upsert(7, "h100"))),
                upsert(pb::upsert::Body::InferencePool(pool_upsert(
                    pb::inference_pool_upsert::Policy::ServeAsAsked("<implicit>".into()),
                ))),
            ],
            Vec::new(),
        ),
    )
    .unwrap();

    assert_eq!(outcome.upserted.workers, [7]);
    assert_eq!(outcome.upserted.worker_sets.len(), 1);
    assert_eq!(outcome.upserted.inference_pools.len(), 1);
    let fleet = store.fleet();
    let pools = fleet.handles.pools.snapshot();
    assert_eq!(pools.as_slice()[0].registry.ids(), [7]);
    let policy = fleet.policy.snapshot();
    let pool = policy.lookup("infra", "chat").unwrap();
    assert_eq!(pool.destinations.len(), 2);

    apply_update(
        &store,
        update(
            Vec::new(),
            vec![
                pb::remove::Key::InferencePool(pb::InferencePoolKey {
                    namespace: "infra".into(),
                    name: "chat".into(),
                }),
                pb::remove::Key::Worker(pb::WorkerKey { worker_id: 7 }),
                pb::remove::Key::WorkerSet(set_key("h100")),
            ],
        ),
    )
    .unwrap();

    assert!(fleet.handles.pools.snapshot().is_empty());
    assert!(fleet.policy.snapshot().is_empty());
    assert_eq!(store.read().registered_worker_ids().count(), 0);
}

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

fn settings_upsert() -> pb::PickSettingsUpsert {
    pb::PickSettingsUpsert {
        tokenizer_mount_dir: Some("/tokenizers".into()),
        tokenizer_warmup: true,
        render_pool_max_idle_per_host: Some(8),
        body_max_request_bytes: 1 << 20,
        body_max_total_bytes: 1 << 30,
        tenant_header: None,
        tenant_label_mode: pb::TenantLabelMode::Allow as i32,
        tenant_label_allow: vec!["acme".into()],
        observation_ttl_secs: 600,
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
    let Destination::Provider(provider) = &pool.destinations[1] else {
        panic!("the second destination is a provider");
    };
    assert_eq!(provider.backend_ref.namespace, "edge");
    assert_eq!(provider.backend_ref.name, "anthropic");
    assert_eq!(provider.api, ApiFormat::Anthropic);
    assert_eq!(provider.models[0].context_window, Some(200_000));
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

#[test]
fn pick_settings_keep_the_allowed_tenants() {
    let settings = pick_settings(settings_upsert()).unwrap();

    assert_eq!(
        settings.tenant_labels,
        TenantLabels::Allow(vec!["acme".into()])
    );
    assert_eq!(settings.tokenizer_mount_dir.as_deref(), Some("/tokenizers"));
    assert_eq!(settings.observation_ttl_secs, 600);
}

/// One update with the four kinds fills the store's fleet state, and the
/// four removes empty it.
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
                upsert(pb::upsert::Body::PickSettings(settings_upsert())),
            ],
            Vec::new(),
        ),
    )
    .unwrap();

    assert_eq!(outcome.upserted.workers, [7]);
    assert_eq!(outcome.upserted.worker_sets.len(), 1);
    assert_eq!(outcome.upserted.inference_pools.len(), 1);
    assert!(outcome.upserted.pick_settings);
    let fleet = store.fleet();
    let pools = fleet.handles.pools.snapshot();
    assert_eq!(pools.as_slice()[0].registry.ids(), [7]);
    let policy = fleet.policy.snapshot();
    let pool = policy.lookup("infra", "chat").unwrap();
    assert_eq!(pool.destinations.len(), 2);
    assert!(fleet.pick_settings.borrow().is_some());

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
                pb::remove::Key::PickSettings(pb::PickSettingsKey {}),
            ],
        ),
    )
    .unwrap();

    assert!(fleet.handles.pools.snapshot().is_empty());
    assert!(fleet.policy.snapshot().is_empty());
    assert!(fleet.pick_settings.borrow().is_none());
    assert_eq!(store.read().registered_worker_ids().count(), 0);
}

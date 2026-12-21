use serde_json::{Value, json};

use super::*;
use kinference_fleet_state::profile::{PickerConfig, PredictorConfig, TokenizeMode};

fn parse(v: Value) -> serde_json::Result<Config> {
    serde_json::from_value(v)
}

fn workerset(name: &str, profile: &str, service: &str) -> Value {
    json!({
        "name": name,
        "profile": profile,
        "discovery": {"service_name": service},
    })
}

#[test]
fn config_without_worker_sets_fails_validate() {
    let cfg = parse(json!({})).expect("parses (pools defaults to empty)");
    let err = cfg
        .validate()
        .expect_err("empty worker_sets should fail validate");
    assert!(err.to_string().contains("at least one"));
}

/// The config ignores a `kv_block_size` that the operator leaves in a
/// worker set.
#[test]
fn a_leftover_block_size_of_a_workerset_is_ignored() {
    let specs = |workerset: Value| {
        let cfg = parse(json!({
            "profile": [{"name": "t"}],
            "workerset": [workerset],
        }))
        .expect("parses");
        cfg.validate().expect("validates");
        cfg.worker_set_specs().expect("resolves")
    };
    let leftover = specs(json!({
        "name": "p", "profile": "t", "kv_block_size": 64,
        "discovery": {"service_name": "svc"},
    }));
    assert_eq!(leftover.len(), 1);
    assert_eq!(leftover, specs(workerset("p", "t", "svc")));
}

#[test]
fn duplicate_workerset_names_fail_validate() {
    let cfg = parse(json!({
        "profile": [{"name": "t"}],
        "workerset": [workerset("dup", "t", "a"), workerset("dup", "t", "b")],
    }))
    .expect("parses");
    let err = cfg
        .validate()
        .expect_err("duplicate workerset names should fail");
    assert!(err.to_string().contains("duplicate workerset name"));
}

/// `render_base_url` reaches the pool spec.
#[test]
fn render_base_url_reaches_the_pool_spec() {
    let mut ws = workerset("p", "t", "svc");
    ws["render_base_url"] = json!("http://render:8000");
    let cfg = parse(json!({
        "profile": [{"name": "t"}],
        "workerset": [ws],
    }))
    .expect("parses");
    cfg.validate().expect("validates");
    let spec = cfg.worker_set_specs().expect("specs").remove(0);
    assert_eq!(
        spec.pool.render_base_url.as_deref(),
        Some("http://render:8000")
    );
}

#[test]
fn workerset_without_service_name_fails_validate() {
    let cfg = parse(json!({
        "profile": [{"name": "t"}],
        "workerset": [{"name": "p", "profile": "t"}],
    }))
    .expect("parses");
    let err = cfg
        .validate()
        .expect_err("workerset without service_name should fail");
    assert!(err.to_string().contains("service_name"));
}

/// Build a minimal valid config with the given `leader_election` section.
fn cfg_with_leader_election(section: Value) -> Config {
    parse(json!({
        "profile": [{"name": "t"}],
        "workerset": [workerset("p", "t", "svc")],
        "leader_election": section,
    }))
    .expect("parses")
}

/// `renew_grace >= lease_duration` makes the holder permanently due for
/// renewal, so the elector never sleeps and rewrites the Lease as fast as
/// the apiserver will accept it. Caught at load.
#[test]
fn renew_grace_at_or_above_lease_duration_is_rejected() {
    for grace in [15, 16, 100] {
        let cfg = cfg_with_leader_election(json!({
            "enabled": true,
            "lease_duration_secs": 15,
            "renew_grace_secs": grace,
        }));
        let err = cfg
            .validate()
            .expect_err("grace >= duration must be rejected");
        let msg = err.to_string();
        assert!(msg.contains("renew_grace_secs"), "got: {msg}");
        assert!(
            msg.contains("lease_duration_secs"),
            "the message must name both values so the fix is obvious: {msg}"
        );
    }
    // The shipped default pair is valid.
    cfg_with_leader_election(json!({"enabled": true}))
        .validate()
        .expect("10 < 15 is fine");
}

#[test]
fn zero_and_empty_leader_election_settings_are_rejected() {
    for section in [
        json!({"enabled": true, "lease_duration_secs": 0}),
        json!({"enabled": true, "renew_grace_secs": 0}),
        json!({"enabled": true, "retry_secs": 0}),
        json!({"enabled": true, "lease_name": "  "}),
    ] {
        cfg_with_leader_election(section).validate().unwrap_err();
    }
}

/// While disabled (the default), the timings are not validated.
#[test]
fn leader_election_defaults_off_and_is_not_validated_when_off() {
    let cfg = cfg_with_leader_election(json!({}));
    assert!(!cfg.leader_election.enabled);
    assert_eq!(cfg.leader_election.lease_name, "kinference");
    assert_eq!(cfg.leader_election.lease_duration_secs, 15);
    assert_eq!(cfg.leader_election.renew_grace_secs, 10);

    cfg_with_leader_election(json!({"lease_duration_secs": 1, "renew_grace_secs": 99}))
        .validate()
        .expect("timings are inert while disabled");
}

/// Build a config with policy and CR-declared worker sets on, and the given
/// `gateway` section.
fn cfg_with_gateway(section: Value) -> Config {
    parse(json!({
        "profile": [{"name": "t"}],
        "policy": {"enabled": true},
        "kubernetes": {"enabled": true},
        "gateway": section,
    }))
    .expect("parses")
}

#[test]
fn the_release_namespace_of_policy_reaches_the_controller() {
    let cfg = parse(json!({
        "profile": [{"name": "t"}],
        "policy": {"enabled": true, "pool_namespace": "inference"},
        "kubernetes": {"enabled": true},
    }))
    .expect("parses");
    assert_eq!(
        cfg.controller().policy.pool_namespace.as_deref(),
        Some("inference")
    );
}

#[test]
fn gateway_defaults_off_and_is_not_validated_when_off() {
    let cfg = cfg_with_gateway(json!({}));
    assert!(!cfg.gateway.enabled);
    assert_eq!(cfg.gateway.listen, "0.0.0.0:8443".parse().unwrap());

    cfg_with_gateway(json!({"secret_namespaces": [""]}))
        .validate()
        .expect("secret namespaces are inert while disabled");
}

#[test]
fn enabled_gateway_requires_policy_and_kubernetes() {
    for (off, other) in [("policy", "kubernetes"), ("kubernetes", "policy")] {
        let mut v = json!({
            "profile": [{"name": "t"}],
            "workerset": [workerset("p", "t", "svc")],
            "gateway": {"enabled": true},
        });
        v[other] = json!({"enabled": true});
        let err = parse(v).expect("parses").validate().unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains(&format!("{off}.enabled")), "got: {msg}");
    }
}

#[test]
fn the_controller_gets_the_secret_namespaces() {
    let cfg = cfg_with_gateway(json!({
        "enabled": true,
        "secret_namespaces": ["edge", "prod"],
    }));
    cfg.validate().expect("valid");
    assert_eq!(cfg.controller().secret_namespaces, ["edge", "prod"]);
}

#[test]
fn a_repeated_secret_namespace_fails_validate() {
    let err = cfg_with_gateway(json!({
        "enabled": true,
        "secret_namespaces": ["prod", "prod"],
    }))
    .validate()
    .unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("secret_namespaces"), "got: {msg}");
}

#[test]
fn a_list_of_gateways_or_another_unknown_gateway_key_fails_parse() {
    for section in [
        json!({"enabled": true, "gateways": []}),
        json!({"enabled": false, "listeners": []}),
    ] {
        parse(json!({"gateway": section})).expect_err("unknown key in the gateway section");
    }
}

#[test]
fn the_inbound_port_of_the_data_plane_defaults_to_8080() {
    assert_eq!(minimal().data_plane.inbound_port.get(), 8080);
    let cfg = parse(json!({
        "profile": [{"name": "t"}],
        "data_plane": {"inbound_port": 9090},
    }))
    .expect("parses");
    assert_eq!(cfg.data_plane.inbound_port.get(), 9090);
    for bad in [json!({"inbound_port": 0}), json!({"port": 8080})] {
        parse(json!({"data_plane": bad})).expect_err("rejected at parse");
    }
}

#[test]
fn a_profile_that_omits_everything_gets_the_struct_defaults() {
    // A profile with no predictor / picker sections still resolves;
    // expected_overlap_alpha defaults to 1.0.
    let cfg = parse(json!({
        "profile": [{"name": "t"}],
        "workerset": [workerset("p", "t", "svc")],
    }))
    .expect("parses");
    cfg.validate().expect("validates");
    let spec = &cfg.worker_set_specs().expect("resolves")[0];
    assert_eq!(spec.pool.profile, "t");
    assert_eq!(spec.pool.predictor.expected_overlap_alpha, 1.0);
    assert_eq!(
        spec.pool.predictor.base_ms,
        PredictorConfig::default().base_ms
    );
    assert_eq!(
        spec.pool.picker.top_k_min,
        PickerConfig::default().top_k_min
    );
    assert_eq!(spec.pool.tokenize_mode, TokenizeMode::default());
}

/// An undefined profile error names both the worker set and the profile,
/// and lists the defined profiles.
#[test]
fn an_undefined_profile_is_rejected_and_names_both_sides() {
    let cfg = parse(json!({
        "profile": [{"name": "h100"}, {"name": "a100"}],
        "workerset": [workerset("ws", "typo-h100", "svc")],
    }))
    .expect("parses");
    let err = cfg.validate().expect_err("unknown profile must fail");
    let msg = err.to_string();
    assert!(msg.contains("ws"), "names the worker set: {msg}");
    assert!(
        msg.contains("typo-h100"),
        "names the missing profile: {msg}"
    );
    assert!(
        msg.contains("a100") && msg.contains("h100"),
        "lists the defined profiles so the typo is obvious: {msg}"
    );
}

/// The config ignores a per-block predictor key, and the profile runs on
/// the per-token defaults.
#[test]
fn a_leftover_per_block_predictor_key_is_ignored() {
    let cfg = parse(json!({
        "profile": [{"name": "t", "predictor": {
            "attention_uncached_block_ms": 2.3,
            "attention_uncached_per_every_block_ms": 0.009,
        }}],
        "workerset": [workerset("a", "t", "svc")],
    }))
    .expect("parses");
    assert_eq!(cfg.profiles[0].predictor, PredictorConfig::default());
}

/// The per-token predictor keys parse next to an unknown key.
#[test]
fn the_per_token_predictor_keys_parse() {
    let cfg = parse(json!({
        "profile": [{"name": "t", "predictor": {
            "attention_uncached_token_ms": 0.08,
            "attention_uncached_per_every_token_ms": 0.0000078125,
            "q_running_penalty_peak_ms": 0,
            "some_unknown_key": 1,
        }}],
        "workerset": [workerset("a", "t", "svc")],
    }))
    .expect("parses");
    let p = &cfg.profiles[0].predictor;
    assert_eq!(p.attention_uncached_token_ms, 0.08);
    assert_eq!(p.attention_uncached_per_every_token_ms, 0.0000078125);
    assert_eq!(p.q_running_penalty_peak_ms, 0.0);
    assert_eq!(p.base_ms, PredictorConfig::default().base_ms);
}

/// Two sets sharing a profile get identical tuning.
#[test]
fn two_worker_sets_sharing_a_profile_get_identical_tuning() {
    let cfg = parse(json!({
        "profile": [{
            "name": "shared",
            "predictor": {"base_ms": 777.0, "expected_overlap_alpha": 0.8},
            "picker": {"top_k_min": 3},
            "tokenize": {"mode": "local"},
        }],
        "workerset": [
            workerset("a", "shared", "svc-a"),
            workerset("b", "shared", "svc-b"),
        ],
    }))
    .expect("parses");
    cfg.validate().expect("validates");
    let specs = cfg.worker_set_specs().expect("resolves");
    assert_eq!(specs.len(), 2);
    assert_eq!(specs[0].pool.predictor.base_ms, 777.0);
    assert_eq!(specs[0].pool.predictor.expected_overlap_alpha, 0.8);
    assert_eq!(specs[0].pool.picker.top_k_min, 3);
    assert_eq!(specs[0].pool.tokenize_mode, TokenizeMode::Local);
    assert_eq!(specs[0].pool.predictor, specs[1].pool.predictor);
    assert_eq!(specs[0].pool.picker, specs[1].pool.picker);
}

#[test]
fn duplicate_profile_names_fail_validate() {
    let cfg = parse(json!({
        "profile": [{"name": "dup"}, {"name": "dup"}],
        "workerset": [workerset("ws", "dup", "svc")],
    }))
    .expect("parses");
    let err = cfg
        .validate()
        .expect_err("duplicate profile names must fail");
    assert!(err.to_string().contains("duplicate profile name"));
}

/// `profile` has no default: a worker set that omits it fails to parse.
#[test]
fn a_workerset_without_a_profile_does_not_parse() {
    let err = parse(json!({
        "workerset": [{"name": "ws", "discovery": {"service_name": "svc"}}],
    }))
    .expect_err("missing profile must not parse");
    assert!(err.to_string().contains("profile"), "got: {err}");
}

/// Helm's `toJson` writes integral numbers without a fraction (`400`, not
/// `400.0`); float fields accept them.
#[test]
fn integral_numbers_load_into_float_fields() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("config.json");
    std::fs::write(
        &path,
        r#"{
  "metrics_poll_ms": 1000,
  "profile": [{"name": "t", "predictor": {"base_ms": 400}}],
  "kubernetes": {"enabled": true}
}"#,
    )
    .expect("write json");
    let cfg = Config::load(&path).expect("loads");
    assert_eq!(cfg.metrics_poll_ms, Some(1000));
    assert_eq!(cfg.profiles[0].predictor.base_ms, 400.0);
}

/// A mistyped top-level key is a startup error, not a silent default.
#[test]
fn unknown_top_level_key_fails_load() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("config.json");
    std::fs::write(&path, r#"{"dashboard_listen": "0.0.0.0:9001"}"#).expect("write json");
    let err = Config::load(&path).expect_err("unknown key must not load");
    assert!(
        format!("{err:#}").contains("dashboard_listen"),
        "the error must name the offending key, got: {err:#}"
    );
}

fn minimal() -> Config {
    parse(json!({
        "profile": [{"name": "t"}],
        "workerset": [workerset("p", "t", "svc")],
    }))
    .expect("parses")
}

/// A config file with a setting that gatewayd now takes from a flag fails
/// to load.
#[test]
fn a_setting_that_moved_to_gatewayd_fails_the_load() {
    for (key, value) in [
        ("body_max_request_kb", json!(64)),
        ("body_max_total_kb", json!(1024)),
        ("metrics", json!({"tenant_labels": "all"})),
        ("tokenize", json!({"local": {"warmup": false}})),
    ] {
        let mut file = json!({});
        file[key] = value;
        let err = parse(file).expect_err("the removed key must not parse");
        assert!(err.to_string().contains(key), "got: {err}");
    }
}

/// The fleet's defaults: one spec per workerset, 1000 ms, 30 s, a 30 s
/// linger and a 600 s backstop.
#[test]
fn fleet_settings_default() {
    let fleet = minimal().fleet().expect("resolves");
    assert_eq!(fleet.specs.len(), 1);
    assert_eq!(fleet.specs[0].pool.name, "p");
    assert_eq!(fleet.workers.poll_ms, 1000);
    assert_eq!(fleet.workers.models_refresh_secs, 30);
    assert_eq!(fleet.workers.observation_ttl, Duration::from_secs(600));
    assert_eq!(fleet.reap.linger, Duration::from_secs(30));
    assert_eq!(fleet.reap.backstop, Duration::from_secs(600));
}

/// A retired pool must outlive observations, so a longer TTL raises the
/// reap backstop with it.
#[test]
fn reap_backstop_follows_a_longer_observation_ttl() {
    let mut cfg = minimal();
    cfg.observation_ttl_secs = Some(900);
    let fleet = cfg.fleet().expect("resolves");
    assert_eq!(fleet.workers.observation_ttl, Duration::from_secs(900));
    assert_eq!(fleet.reap.backstop, Duration::from_secs(900));
}

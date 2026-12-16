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

    cfg_with_gateway(json!({"gateways": [{"name": "no-namespace"}]}))
        .validate()
        .expect("gateway names are inert while disabled");
}

#[test]
fn enabled_gateway_with_well_formed_names_is_accepted() {
    cfg_with_gateway(json!({
        "enabled": true,
        "listen": "0.0.0.0:9443",
        "gateways": [{"name": "edge/llm"}, {"name": "edge/batch"}],
    }))
    .validate()
    .expect("valid");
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
fn malformed_and_duplicate_gateway_names_are_rejected() {
    for gateways in [
        json!([{"name": "llm"}]),
        json!([{"name": "/llm"}]),
        json!([{"name": "edge/"}]),
        json!([{"name": "edge/llm"}, {"name": "edge/llm"}]),
    ] {
        cfg_with_gateway(json!({
            "enabled": true,
            "gateways": gateways,
        }))
        .validate()
        .unwrap_err();
    }
}

/// The `gateway` section of the config stream design, without `tls`.
#[test]
fn enabled_gateway_with_listeners_is_accepted() {
    let cfg = cfg_with_gateway(json!({
        "enabled": true,
        "gateways": [{
            "name": "edge/llm",
            "listeners": [{
                "name": "http",
                "port": 8080,
                "hostname": "llm.example.com",
                "pool": "prod/chat",
            }],
        }],
    }));
    cfg.validate().expect("valid");
    let listener = &cfg.gateway.gateways[0].listeners[0];
    assert_eq!(listener.port.get(), 8080);
    assert_eq!(listener.hostname.as_deref(), Some("llm.example.com"));
}

/// A `gateway` section with one `tls` listener, with `namespaces` under
/// `secret_namespaces`.
fn cfg_with_tls_listener(namespaces: &[&str]) -> Config {
    cfg_with_gateway(json!({
        "enabled": true,
        "secret_namespaces": namespaces,
        "gateways": [{
            "name": "edge/llm",
            "listeners": [{
                "name": "https",
                "port": 443,
                "hostname": "llm.example.com",
                "tls": {"certificate_refs": ["edge/llm-cert"]},
                "pool": "prod/chat",
            }],
        }],
    }))
}

#[test]
fn a_listener_with_tls_is_accepted_and_the_controller_gets_the_namespaces() {
    let cfg = cfg_with_tls_listener(&["edge", "prod"]);
    cfg.validate().expect("valid");
    assert_eq!(cfg.controller().secret_namespaces, ["edge", "prod"]);
}

#[test]
fn a_certificate_ref_outside_secret_namespaces_fails_validate() {
    let err = cfg_with_tls_listener(&["prod"]).validate().unwrap_err();
    let msg = format!("{err:#}");
    assert!(msg.contains("secret_namespaces"), "got: {msg}");
}

#[test]
fn a_listener_with_port_zero_or_without_a_pool_fails_parse() {
    for listener in [
        json!({"name": "http", "port": 0, "pool": "prod/chat"}),
        json!({"name": "http", "port": 70000, "pool": "prod/chat"}),
        json!({"name": "http", "port": 8080}),
    ] {
        parse(json!({
            "gateway": {"gateways": [{"name": "edge/llm", "listeners": [listener]}]},
        }))
        .expect_err("rejected at parse");
    }
}

#[test]
fn unknown_gateway_key_fails_parse() {
    parse(json!({
        "gateway": {"enabled": false, "listeners": []},
    }))
    .expect_err("unknown key in the gateway section");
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

/// `metrics.tenant_labels` accepts its three forms, and an absent section
/// means `none`.
#[test]
fn tenant_labels_accepts_its_three_forms() {
    let labels = |metrics: Option<Value>| -> TenantLabels {
        let mut v = json!({});
        if let Some(m) = metrics {
            v["metrics"] = m;
        }
        parse(v).expect("parses").metrics.tenant_labels
    };
    assert_eq!(
        labels(None),
        TenantLabels::None,
        "absent section means none"
    );
    assert_eq!(
        labels(Some(json!({}))),
        TenantLabels::None,
        "absent key too"
    );
    assert_eq!(
        labels(Some(json!({"tenant_labels": "none"}))),
        TenantLabels::None
    );
    assert_eq!(
        labels(Some(json!({"tenant_labels": "all"}))),
        TenantLabels::All
    );
    assert_eq!(
        labels(Some(json!({"tenant_labels": ["acme", "globex"]}))),
        TenantLabels::Allow(vec!["acme".into(), "globex".into()])
    );
    // An empty list is how a templating tool spells "none".
    assert_eq!(
        labels(Some(json!({"tenant_labels": []}))),
        TenantLabels::None
    );
}

/// A mistyped value fails the parse, with an error naming the accepted
/// forms, rather than falling back to the default.
#[test]
fn a_mistyped_tenant_labels_value_is_rejected_rather_than_defaulted() {
    let err = parse(json!({
        "metrics": {"tenant_labels": "sure"},
    }))
    .expect_err("a bogus tenant_labels value must not parse");
    let msg = err.to_string();
    assert!(
        msg.contains("none") && msg.contains("all"),
        "the error must name the accepted forms, got: {msg}"
    );
    assert!(
        msg.contains("sure"),
        "the error must quote what was actually written, got: {msg}"
    );
}

/// The body caps are configured in KB and parse as written.
///
/// The default is the KB figure, and the old `_bytes` keys are rejected by
/// `deny_unknown_fields`, so a byte value can't be read as KB.
#[test]
fn body_caps_are_configured_in_kb() {
    let cfg = parse(json!({
        "body_max_total_kb": 1024,
        "body_max_request_kb": 64,
    }))
    .expect("parses");
    assert_eq!(cfg.body_max_total_kb, Some(1024));
    assert_eq!(cfg.body_max_request_kb, Some(64));

    // The old spelling is a startup error.
    let err = parse(json!({
        "body_max_total_bytes": 268435456,
    }))
    .expect_err("the old key must not parse");
    let msg = err.to_string();
    assert!(
        msg.contains("body_max_total_bytes"),
        "the error must name the offending key, got: {msg}"
    );
    assert!(
        msg.contains("body_max_total_kb"),
        "and list the accepted ones, got: {msg}"
    );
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

/// The pick settings' defaults: 256 MiB and 8 MiB in bytes, and 600 s.
#[test]
fn pick_settings_default() {
    let settings = minimal().pick_settings();
    assert_eq!(settings.body_max_total_bytes, 256 * 1024 * 1024);
    assert_eq!(settings.body_max_request_bytes, 8 * 1024 * 1024);
    assert_eq!(settings.observation_ttl_secs, 600);
}

/// The pick settings hold the body caps of the file, in bytes.
#[test]
fn pick_settings_send_the_body_caps_in_bytes() {
    let mut cfg = minimal();
    cfg.body_max_total_kb = Some(1024);
    cfg.body_max_request_kb = Some(64);
    let settings = cfg.pick_settings();
    assert_eq!(settings.body_max_total_bytes, 1024 * 1024);
    assert_eq!(settings.body_max_request_bytes, 64 * 1024);
}

/// The pick settings hold the `tokenize` and `metrics` sections of the file.
#[test]
fn pick_settings_send_the_tokenize_and_metrics_sections() {
    let cfg = parse(json!({
        "profile": [{"name": "t"}],
        "workerset": [workerset("p", "t", "svc")],
        "tokenize": {
            "pool_max_idle_per_host": 32,
            "local": {"mount_dir": "/etc/tokenizers", "warmup": false},
        },
        "metrics": {"tenant_labels": ["acme"]},
    }))
    .expect("parses");
    let settings = cfg.pick_settings();
    assert_eq!(
        settings.tokenizer_mount_dir.as_deref(),
        Some("/etc/tokenizers")
    );
    assert!(!settings.tokenizer_warmup);
    assert_eq!(settings.render_pool_max_idle_per_host, Some(32));
    assert_eq!(
        settings.tenant_labels,
        StreamTenantLabels::Allow(vec!["acme".into()])
    );

    let defaults = minimal().pick_settings();
    assert_eq!(defaults.tokenizer_mount_dir, None);
    assert!(defaults.tokenizer_warmup);
    assert_eq!(defaults.tenant_labels, StreamTenantLabels::None);
}

/// An absurd KB value clamps at `u64::MAX` instead of wrapping to a tiny cap.
#[test]
fn body_limits_saturate_instead_of_wrapping() {
    let mut cfg = minimal();
    cfg.body_max_total_kb = Some(u64::MAX);
    cfg.body_max_request_kb = Some(u64::MAX / 2);
    let settings = cfg.pick_settings();
    assert_eq!(settings.body_max_total_bytes, u64::MAX);
    assert_eq!(settings.body_max_request_bytes, u64::MAX);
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
    assert_eq!(cfg.pick_settings().observation_ttl_secs, 900);
}

use super::*;

#[test]
fn policy_from_guide_example() {
    let spec: InferencePolicySpec = serde_json::from_value(serde_yaml_lite(
        r#"{"unmatched":"ServeLocal",
                "rules":[{"name":"cheap-when-simple",
                          "matches":[{"model":"bar","qos":["batch"]}],
                          "route":{"consider":[{"models":{"names":["foo","bar"]}}],
                                   "exclude":[{"name":"keep-long-prompts-off-a100",
                                               "if":{"inputTokens":{"greaterThan":32000}},
                                               "drop":{"backend":{"name":"workers-a100"}}}],
                                   "select":[{"minimize":"PredictedTTFT"}],
                                   "tieBreak":["Random"],
                                   "onEmpty":"Reject"}}]}"#,
    ))
    .unwrap();
    assert_eq!(spec.unmatched, Unmatched::ServeLocal);
    let rule = &spec.rules[0];
    assert_eq!(rule.name, "cheap-when-simple");
    // Predicates stay untyped here; `predicate.rs` compiles them.
    assert_eq!(
        rule.matches[0].model.as_ref().unwrap(),
        &serde_json::json!("bar")
    );
    assert_eq!(
        rule.matches[0].qos.as_ref().unwrap(),
        &serde_json::json!(["batch"])
    );
    let ex = &rule.route.exclude[0];
    assert_eq!(ex.name, "keep-long-prompts-off-a100");
    assert!(ex.if_.is_some(), "the `if` keyword must map to if_");
    assert_eq!(
        ex.drop.backend.as_ref().unwrap().name.as_ref().unwrap(),
        &serde_json::json!("workers-a100")
    );
    assert_eq!(rule.route.select[0].minimize, Some(Minimize::PredictedTTFT));
    assert_eq!(rule.route.tie_break, vec![TieBreak::Random]);
    assert_eq!(rule.route.on_empty, OnEmpty::Reject);
}

#[test]
fn weighted_partition_parses() {
    let spec: InferencePolicySpec = serde_json::from_value(serde_yaml_lite(
        r#"{"rules":[{"name":"split","route":{
                 "consider":[{"name":"h100-share","models":{"names":["bar"]},
                              "backends":{"names":["workers-h100"]},"weight":70},
                             {"name":"a100-share","models":{"names":["bar"]},
                              "backends":{"names":["workers-a100"]},"weight":30}],
                 "select":[{"minimize":"PredictedTTFT"}]}}]}"#,
    ))
    .unwrap();
    let consider = &spec.rules[0].route.consider;
    assert_eq!(consider[0].weight, Some(70));
    assert_eq!(consider[1].weight, Some(30));
}

#[test]
fn defaults_match_the_crd_schema() {
    // Route omitting tieBreak/onEmpty/consider/exclude.
    let spec: InferencePolicySpec = serde_json::from_value(serde_yaml_lite(
        r#"{"rules":[{"name":"r","route":{"select":[{"minimize":"PredictedTTFT"}]}}]}"#,
    ))
    .unwrap();
    // `unmatched` defaults to ServeLocal, `onEmpty` to Reject.
    assert_eq!(spec.unmatched, Unmatched::ServeLocal);
    assert_eq!(spec.rules[0].route.on_empty, OnEmpty::Reject);
    assert!(
        spec.rules[0].route.consider.is_empty(),
        "empty consider = fromRequest default"
    );
    assert!(
        spec.rules[0].matches.is_empty(),
        "no matches = matches everything"
    );
}

#[test]
fn order_tier_parses_as_alternative_to_minimize() {
    let spec: InferencePolicySpec = serde_json::from_value(serde_yaml_lite(
        r#"{"rules":[{"name":"r","route":{"select":[{"order":["a","b"]}]}}]}"#,
    ))
    .unwrap();
    let tier = &spec.rules[0].route.select[0];
    assert_eq!(tier.order, vec!["a", "b"]);
    assert_eq!(tier.minimize, None, "exactly one of minimize or order");
}

/// gatewayd reads this JSON from the config stream, so every key is a wire
/// contract.
#[test]
fn policy_spec_json_is_pinned() {
    let full = serde_json::json!({
        "unmatched": "Reject",
        "rules": [
            {
                "name": "full",
                "matches": [{
                    "model": "bar",
                    "inputTokens": {"greaterThan": 32000},
                    "maxTokens": {"lessThan": 512},
                    "tenant": ["a", "b"],
                    "qos": ["batch"],
                    "tag": {"containsAll": ["x"]}
                }],
                "route": {
                    "consider": [{
                        "name": "share",
                        "type": "Local",
                        "weight": 70,
                        "models": {"fromRequest": true, "names": ["foo"]},
                        "backends": {
                            "type": "Provider",
                            "names": ["workers-h100"],
                            "selector": {"matchLabels": {"tier": "shared"}}
                        }
                    }],
                    "exclude": [{
                        "name": "drop-some",
                        "if": {"tenant": ""},
                        "drop": {
                            "contextWindow": {"lessThan": 8000},
                            "predictedTTFT": {"greaterThan": 500},
                            "prefixCacheHitRatio": {"lessThan": 0.5},
                            "queuedPrompts": {"greaterThan": 0},
                            "kvCacheUsage": {"greaterThan": 0.9},
                            "model": {"name": "foo"},
                            "backend": {
                                "type": "Provider",
                                "name": "workers-a100",
                                "readyEndpoints": {"lessThan": 1},
                                "observedTTFTP95": {"greaterThan": 900},
                                "budgetExhausted": true
                            }
                        }
                    }],
                    "select": [{
                        "type": "Local",
                        "backends": {"names": ["workers-h100"]},
                        "minimize": "PredictedTTFT",
                        "order": ["a", "b"]
                    }],
                    "tieBreak": ["PreferLocal", "Random"],
                    "onEmpty": "FallThrough"
                }
            },
            {
                "name": "other-variants",
                "route": {
                    "select": [{"type": "Provider", "minimize": "EstimatedTTFT"}],
                    "onEmpty": "Reject"
                }
            }
        ]
    });
    let spec: InferencePolicySpec = serde_json::from_value(full.clone()).unwrap();
    assert_eq!(serde_json::to_value(&spec).unwrap(), full);

    // An absent optional field stays absent.
    let minimal: InferencePolicySpec = serde_json::from_value(serde_json::json!({
        "rules": [{"name": "r", "route": {"select": [{"order": ["a"]}]}}]
    }))
    .unwrap();
    assert_eq!(
        serde_json::to_value(&minimal).unwrap(),
        serde_json::json!({
            "unmatched": "ServeLocal",
            "rules": [{
                "name": "r",
                "route": {"select": [{"order": ["a"]}], "onEmpty": "Reject"}
            }]
        })
    );
    assert_eq!(
        serde_json::to_value(InferencePolicySpec::default()).unwrap(),
        serde_json::json!({"unmatched": "ServeLocal"})
    );
}

fn serde_yaml_lite(s: &str) -> serde_json::Value {
    serde_json::from_str(s).expect("test fixture is valid JSON")
}

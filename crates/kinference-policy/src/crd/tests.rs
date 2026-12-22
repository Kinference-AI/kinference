use super::*;

/// The YAML in `charts/kinference-crds/templates/` is the contract; these check
/// that our types deserialize its examples.
#[test]
fn worker_set_from_guide_example() {
    let y = serde_yaml_lite(
        r#"{"serviceRef":{"name":"vllm-h100","port":"openai"},
                "modelDiscovery":{"mode":"Endpoint","interval":"30s"},
                "models":[{"name":"meta-llama/Llama-3.3-70B-Instruct","aliases":["bar"]},
                          {"name":"neuralmagic/Llama-3.3-70B-Instruct-FP8","aliases":["bar"]}]}"#,
    );
    let spec: InferenceWorkerSetSpec = serde_json::from_value(y).unwrap();
    assert_eq!(spec.service_ref.name, "vllm-h100");
    assert_eq!(
        spec.service_ref.port.as_ref().unwrap().as_name(),
        Some("openai")
    );
    // Two upstream models sharing an alias are interchangeable.
    assert_eq!(spec.models.len(), 2);
    assert_ne!(spec.models[0].name, spec.models[1].name);
    assert_eq!(spec.models[0].aliases, spec.models[1].aliases);
    assert_eq!(spec.models[0].aliases, vec!["bar".to_string()]);
}

#[test]
fn allowed_namespaces_parse_and_default_to_empty() {
    let ws: InferenceWorkerSetSpec = serde_json::from_value(serde_yaml_lite(
        r#"{"serviceRef":{"name":"s"},"allowedNamespaces":["infra","team-b"]}"#,
    ))
    .unwrap();
    assert_eq!(ws.allowed_namespaces, ["infra", "team-b"]);
    let prov: InferenceProviderSpec = serde_json::from_value(serde_yaml_lite(
        r#"{"baseURL":"https://api.example.com","allowedNamespaces":["infra"]}"#,
    ))
    .unwrap();
    assert_eq!(prov.allowed_namespaces, ["infra"]);

    let ws: InferenceWorkerSetSpec =
        serde_json::from_value(serde_yaml_lite(r#"{"serviceRef":{"name":"s"}}"#)).unwrap();
    assert!(ws.allowed_namespaces.is_empty());
}

#[test]
fn numeric_port_parses_as_number() {
    let spec: InferenceWorkerSetSpec = serde_json::from_value(serde_yaml_lite(
        r#"{"serviceRef":{"name":"s","port":8000}}"#,
    ))
    .unwrap();
    let port = spec.service_ref.port.unwrap();
    assert_eq!(port.as_number(), Some(8000));
    assert_eq!(port.as_name(), None, "a numeric port has no name");
}

#[test]
fn pool_with_policy_ref_and_mixed_destinations() {
    let spec: InferencePoolSpec = serde_json::from_value(serde_yaml_lite(
            r#"{"destinations":[{"kind":"InferenceWorkerSet","name":"workers-h100"},
                                {"kind":"InferenceWorkerSet","selector":{"matchLabels":{"tier":"shared"}}}],
                "policyRef":{"name":"chat-policy"}}"#,
        ))
        .unwrap();
    assert_eq!(spec.destinations.len(), 2);
    assert_eq!(spec.destinations[0].name.as_deref(), Some("workers-h100"));
    assert!(spec.destinations[1].selector.is_some());
    assert_eq!(spec.policy_ref.unwrap().name, "chat-policy");
}

#[test]
fn pool_without_policy_ref_is_valid() {
    // "Omitting it means serve every request as asked."
    let spec: InferencePoolSpec = serde_json::from_value(serde_yaml_lite("{}")).unwrap();
    assert!(spec.policy_ref.is_none());
    assert!(
        spec.destinations.is_empty(),
        "empty = every IWS in the namespace"
    );
}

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
    let md = ModelDiscovery::default();
    assert_eq!(md.mode, ModelDiscoveryMode::Endpoint);
    assert_eq!(md.interval, "30s");
    assert_eq!(md.interval, "30s");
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

/// The hand-written root names the resource that the chart's CRD declares.
#[test]
fn policy_root_names_the_resource() {
    use kube::Resource;
    assert_eq!(InferencePolicy::kind(&()), "InferencePolicy");
    assert_eq!(
        InferencePolicy::api_version(&()),
        "kinference.buoyant.io/v1alpha1"
    );
    assert_eq!(
        InferencePolicy::url_path(&(), Some("ns")),
        "/apis/kinference.buoyant.io/v1alpha1/namespaces/ns/inferencepolicies"
    );

    let policy: InferencePolicy = serde_json::from_value(serde_json::json!({
        "apiVersion": "kinference.buoyant.io/v1alpha1",
        "kind": "InferencePolicy",
        "metadata": {"name": "p", "namespace": "ns"},
        "spec": {"unmatched": "Reject"}
    }))
    .unwrap();
    assert_eq!(policy.meta().name.as_deref(), Some("p"));
    assert_eq!(policy.spec.unmatched, Unmatched::Reject);
    assert!(policy.status.is_none());
}

/// An absent provider `path` means "dispatch on whatever the client sent", so
/// it stays `None`.
#[test]
fn provider_path_is_optional() {
    let with: InferenceProviderSpec = serde_json::from_value(serde_yaml_lite(
        r#"{"baseURL":"https://databricks.example.com","api":"OpenAI",
            "path":"/serving-endpoints/chat/completions",
            "models":[{"name":"vendor/model"}]}"#,
    ))
    .unwrap();
    assert_eq!(
        with.path.as_deref(),
        Some("/serving-endpoints/chat/completions")
    );

    let without: InferenceProviderSpec = serde_json::from_value(serde_yaml_lite(
        r#"{"baseURL":"https://databricks.example.com","api":"OpenAI",
            "models":[{"name":"vendor/model"}]}"#,
    ))
    .unwrap();
    assert_eq!(without.path, None, "an omitted path rewrites nothing");
}

/// Lets tests be written in the CRD's shape without a YAML dependency.
/// An `InferenceProvider` with every field of `baseURL`, `tls` and `auth`.
#[test]
fn a_provider_parses_each_backend_field() {
    let spec: InferenceProviderSpec = serde_json::from_value(serde_yaml_lite(
        r#"{"baseURL":"https://api.example.com/v1",
            "tls":{"ca":{"name":"roots"},"sni":"example.com","alpn":["h2","http/1.1"],
                   "insecureSkipVerify":true},
            "auth":{"type":"OAuth2",
                    "apiKey":{"secretRef":{"name":"key","key":"token"},
                              "header":"x-api-key","prefix":""},
                    "oauth2":{"tokenURL":"https://idp.example.com/token","clientID":"gw",
                              "clientSecretRef":{"name":"oauth","key":"secret"},
                              "scopes":["all-apis"],"clientAuthMethod":"ClientSecretPost"}}}"#,
    ))
    .unwrap();
    assert_eq!(spec.base_url.as_deref(), Some("https://api.example.com/v1"));
    let tls = spec.tls.unwrap();
    assert_eq!(tls.ca.unwrap().name.as_deref(), Some("roots"));
    assert_eq!(tls.sni.as_deref(), Some("example.com"));
    assert_eq!(tls.alpn.unwrap(), ["h2", "http/1.1"]);
    assert!(tls.insecure_skip_verify);
    let auth = spec.auth.unwrap();
    assert_eq!(auth.r#type.as_deref(), Some("OAuth2"));
    let api_key = auth.api_key.unwrap();
    let secret_ref = api_key.secret_ref.unwrap();
    assert_eq!(secret_ref.name.as_deref(), Some("key"));
    assert_eq!(secret_ref.key.as_deref(), Some("token"));
    assert_eq!(api_key.header.as_deref(), Some("x-api-key"));
    assert_eq!(api_key.prefix.as_deref(), Some(""));
    let oauth2 = auth.oauth2.unwrap();
    assert_eq!(
        oauth2.token_url.as_deref(),
        Some("https://idp.example.com/token")
    );
    assert_eq!(oauth2.client_id.as_deref(), Some("gw"));
    assert_eq!(
        oauth2.client_secret_ref.unwrap().key.as_deref(),
        Some("secret")
    );
    assert_eq!(oauth2.scopes, ["all-apis"]);
    assert_eq!(
        oauth2.client_auth_method.as_deref(),
        Some("ClientSecretPost")
    );
}

/// A provider whose `tls` and `auth` break the schema still parses.
#[test]
fn a_provider_with_nonconforming_backend_fields_parses() {
    let spec: InferenceProviderSpec = serde_json::from_value(serde_yaml_lite(
        r#"{"tls":{"alpn":["spdy"]},
            "auth":{"type":"Kerberos","apiKey":{},"oauth2":{"clientAuthMethod":"Mutual"}}}"#,
    ))
    .unwrap();
    assert!(spec.base_url.is_none());
    assert_eq!(spec.tls.unwrap().alpn.unwrap(), ["spdy"]);
    let auth = spec.auth.unwrap();
    assert_eq!(auth.r#type.as_deref(), Some("Kerberos"));
    assert!(auth.api_key.unwrap().secret_ref.is_none());
}

fn serde_yaml_lite(s: &str) -> serde_json::Value {
    serde_json::from_str(s).expect("test fixture is valid JSON")
}

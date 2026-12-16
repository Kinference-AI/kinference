use super::*;

#[test]
fn an_empty_or_repeated_secret_namespace_is_rejected() {
    for (namespaces, bad) in [(vec!["edge", ""], ""), (vec!["edge", "edge"], "edge")] {
        let cfg = GatewayConfig {
            secret_namespaces: namespaces.into_iter().map(str::to_string).collect(),
            ..GatewayConfig::default()
        };
        assert_eq!(cfg.validate(), Err(Error::SecretNamespace(bad.to_string())),);
    }
}

#[test]
fn the_list_of_gateways_is_an_unknown_field() {
    let parsed: Result<GatewayConfig, _> =
        serde_json::from_value(serde_json::json!({"gateways": []}));
    assert!(parsed.is_err());
}

#[test]
fn the_inbound_port_defaults_to_8080_and_is_never_zero() {
    let parsed: DataPlaneConfig = serde_json::from_value(serde_json::json!({})).unwrap();
    assert_eq!(parsed.inbound_port.get(), 8080);
    let zero: Result<DataPlaneConfig, _> =
        serde_json::from_value(serde_json::json!({"inbound_port": 0}));
    assert!(zero.is_err());
}

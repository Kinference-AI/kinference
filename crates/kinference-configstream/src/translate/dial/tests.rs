use kinference_resources::backend::validate;
use kinference_resources::crd::InferenceProviderSpec;

use super::*;

fn ok(json: serde_json::Value) -> pb::ProviderDial {
    let spec: InferenceProviderSpec = serde_json::from_value(json).expect("a provider spec");
    provider_dial("prod", &validate(&spec).expect("a valid backend"))
}

fn api_key(d: &pb::ProviderDial) -> &pb::ApiKeyAuth {
    match d.auth.as_ref().and_then(|a| a.kind.as_ref()) {
        Some(pb::backend_auth::Kind::ApiKey(a)) => a,
        other => panic!("expected an API key: {other:?}"),
    }
}

const BOTH: [i32; 2] = [pb::AlpnProtocol::H2 as i32, pb::AlpnProtocol::Http11 as i32];

#[test]
fn the_base_url_gives_the_host_the_port_and_the_path_prefix() {
    for (url, host, port, prefix, tls) in [
        ("https://api.example.com", "api.example.com", 443, "", true),
        ("https://api.example.com/", "api.example.com", 443, "", true),
        (
            "https://api.example.com/v1",
            "api.example.com",
            443,
            "/v1",
            true,
        ),
        (
            "https://api.example.com:8443/a/b",
            "api.example.com",
            8443,
            "/a/b",
            true,
        ),
        ("http://echo.prod.svc", "echo.prod.svc", 80, "", false),
        ("http://10.0.0.1:8080", "10.0.0.1", 8080, "", false),
    ] {
        let d = ok(serde_json::json!({"baseURL": url}));
        assert_eq!((d.host.as_str(), d.port), (host, port), "{url}");
        assert_eq!(d.path_prefix, prefix, "{url}");
        assert_eq!(d.tls.is_some(), tls, "{url}");
        assert_eq!(d.auth, None, "{url}");
    }
}

#[test]
fn an_https_url_without_tls_settings_offers_both_protocols() {
    let d = ok(serde_json::json!({"baseURL": "https://api.example.com"}));
    assert_eq!(
        d.tls,
        Some(pb::BackendTls {
            ca: None,
            sni: String::new(),
            alpn: BOTH.to_vec(),
            insecure_skip_verify: false,
        }),
    );
}

#[test]
fn tls_settings_travel_with_the_ca_in_the_objects_namespace() {
    let d = ok(serde_json::json!({
        "baseURL": "https://api.example.com",
        "tls": {"ca": {"name": "roots"}, "sni": "example.com", "alpn": ["http/1.1"],
                "insecureSkipVerify": true},
    }));
    assert_eq!(
        d.tls,
        Some(pb::BackendTls {
            ca: Some(pb::SecretKey {
                namespace: "prod".to_string(),
                name: "roots".to_string(),
            }),
            sni: "example.com".to_string(),
            alpn: vec![pb::AlpnProtocol::Http11 as i32],
            insecure_skip_verify: true,
        }),
    );
}

#[test]
fn an_empty_alpn_list_offers_none_and_an_absent_one_offers_both() {
    let none = ok(serde_json::json!({"baseURL": "https://a.example.com", "tls": {"alpn": []}}));
    assert!(none.tls.unwrap().alpn.is_empty());
    let both = ok(serde_json::json!({"baseURL": "https://a.example.com", "tls": {}}));
    assert_eq!(both.tls.unwrap().alpn, BOTH);
}

#[test]
fn an_api_key_defaults_the_header_and_the_prefix() {
    let d = ok(serde_json::json!({
        "baseURL": "https://api.example.com",
        "auth": {"type": "ApiKey", "apiKey": {"secretRef": {"name": "openai", "key": "token"}}},
    }));
    assert_eq!(
        api_key(&d),
        &pb::ApiKeyAuth {
            secret: Some(pb::SecretKey {
                namespace: "prod".to_string(),
                name: "openai".to_string(),
            }),
            data_key: "token".to_string(),
            header: "authorization".to_string(),
            prefix: "Bearer ".to_string(),
        },
    );
    let (secret, data_key) = credential(&d).unwrap();
    assert_eq!((secret.name.as_str(), data_key), ("openai", "token"));
}

#[test]
fn an_api_key_keeps_its_header_and_an_empty_prefix() {
    let d = ok(serde_json::json!({
        "baseURL": "https://api.example.com",
        "auth": {"type": "ApiKey", "apiKey": {
            "secretRef": {"name": "anthropic", "key": "token"},
            "header": "x-api-key", "prefix": "",
        }},
    }));
    assert_eq!(api_key(&d).header, "x-api-key");
    assert_eq!(api_key(&d).prefix, "");
}

#[test]
fn oauth2_travels_with_the_basic_method_by_default() {
    let oauth2 = |method: Option<&str>| {
        let d = ok(serde_json::json!({
            "baseURL": "https://api.example.com",
            "auth": {"type": "OAuth2", "oauth2": {
                "tokenURL": "https://idp.example.com/token", "clientID": "gw",
                "clientSecretRef": {"name": "oauth", "key": "secret"},
                "scopes": ["all-apis"], "clientAuthMethod": method,
            }},
        }));
        let (secret, data_key) = credential(&d).unwrap();
        assert_eq!(
            (secret.namespace.as_str(), secret.name.as_str()),
            ("prod", "oauth")
        );
        assert_eq!(data_key, "secret");
        match d.auth.unwrap().kind.unwrap() {
            pb::backend_auth::Kind::Oauth2(a) => a,
            other @ pb::backend_auth::Kind::ApiKey(_) => panic!("expected OAuth2: {other:?}"),
        }
    };
    let basic = oauth2(None);
    assert_eq!(basic.token_url, "https://idp.example.com/token");
    assert_eq!(basic.client_id, "gw");
    assert_eq!(basic.scopes, ["all-apis"]);
    let basic_method = pb::ClientAuthMethod::ClientSecretBasic as i32;
    assert_eq!(basic.client_auth_method, basic_method);
    assert_eq!(
        oauth2(Some("ClientSecretBasic")).client_auth_method,
        basic_method
    );
    assert_eq!(
        oauth2(Some("ClientSecretPost")).client_auth_method,
        pb::ClientAuthMethod::ClientSecretPost as i32,
    );
}

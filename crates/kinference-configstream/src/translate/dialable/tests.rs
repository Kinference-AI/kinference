use super::*;

fn spec(json: serde_json::Value) -> GatewayBackendSpec {
    serde_json::from_value(json).expect("a GatewayBackend spec")
}

fn ok(json: serde_json::Value) -> pb::Dialable {
    dialable("prod", &spec(json)).expect("a dialable backend")
}

fn err(json: serde_json::Value) -> InvalidBackend {
    dialable("prod", &spec(json)).expect_err("an invalid backend")
}

fn api_key(d: &pb::Dialable) -> &pb::ApiKeyAuth {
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
fn a_base_url_that_gatewayd_cannot_dial_is_invalid() {
    for url in [
        "",
        "api.example.com",
        "/v1",
        "ftp://api.example.com",
        "https://",
        "https://api.example.com:0",
        "https://api.example.com/v1?key=x",
        "not a url",
    ] {
        assert_eq!(
            err(serde_json::json!({"baseURL": url})),
            InvalidBackend::BaseUrl,
            "{url}",
        );
    }
    assert_eq!(err(serde_json::json!({})), InvalidBackend::BaseUrl);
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
fn invalid_tls_settings_are_named() {
    for (tls, base_url, want) in [
        (
            serde_json::json!({}),
            "http://a.example.com",
            InvalidBackend::TlsWithoutHttps,
        ),
        (
            serde_json::json!({"alpn": ["spdy"]}),
            "https://a.example.com",
            InvalidBackend::Alpn("spdy".to_string()),
        ),
        (
            serde_json::json!({"ca": {}}),
            "https://a.example.com",
            InvalidBackend::CaRef,
        ),
        (
            serde_json::json!({"ca": {"name": ""}}),
            "https://a.example.com",
            InvalidBackend::CaRef,
        ),
    ] {
        assert_eq!(
            err(serde_json::json!({"baseURL": base_url, "tls": tls})),
            want
        );
    }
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

#[test]
fn invalid_auth_is_named() {
    let secret_ref = serde_json::json!({"name": "s", "key": "k"});
    let oauth2 = |patch: serde_json::Value| {
        let mut block = serde_json::json!({
            "tokenURL": "https://idp.example.com/token", "clientID": "gw",
            "clientSecretRef": secret_ref,
        });
        block
            .as_object_mut()
            .unwrap()
            .extend(patch.as_object().unwrap().clone());
        serde_json::json!({"type": "OAuth2", "oauth2": block})
    };
    for (auth, want) in [
        (serde_json::json!({}), InvalidBackend::AuthType),
        (
            serde_json::json!({"type": "Kerberos"}),
            InvalidBackend::AuthType,
        ),
        (
            serde_json::json!({"type": "ApiKey"}),
            InvalidBackend::AuthBlock("apiKey"),
        ),
        (
            serde_json::json!({"type": "OAuth2"}),
            InvalidBackend::AuthBlock("oauth2"),
        ),
        (
            serde_json::json!({"type": "ApiKey", "apiKey": {}}),
            InvalidBackend::SecretRef("auth.apiKey.secretRef"),
        ),
        (
            serde_json::json!({"type": "ApiKey", "apiKey": {"secretRef": {"name": "s", "key": ""}}}),
            InvalidBackend::SecretRef("auth.apiKey.secretRef"),
        ),
        (
            serde_json::json!({"type": "ApiKey", "apiKey": {
                "secretRef": secret_ref, "header": "not a header"}}),
            InvalidBackend::Header("not a header".to_string()),
        ),
        (
            oauth2(serde_json::json!({"tokenURL": "/token"})),
            InvalidBackend::TokenUrl,
        ),
        (
            oauth2(serde_json::json!({"tokenURL": null})),
            InvalidBackend::TokenUrl,
        ),
        (
            oauth2(serde_json::json!({"clientID": ""})),
            InvalidBackend::ClientId,
        ),
        (
            oauth2(serde_json::json!({"clientSecretRef": {"key": "k"}})),
            InvalidBackend::SecretRef("auth.oauth2.clientSecretRef"),
        ),
        (
            oauth2(serde_json::json!({"clientAuthMethod": "Mutual"})),
            InvalidBackend::ClientAuthMethod("Mutual".to_string()),
        ),
    ] {
        assert_eq!(
            err(serde_json::json!({"baseURL": "https://api.example.com", "auth": auth})),
            want,
        );
    }
}

use super::*;

fn spec(json: serde_json::Value) -> InferenceProviderSpec {
    serde_json::from_value(json).expect("a provider spec")
}

fn ok(json: serde_json::Value) -> ProviderBackend {
    validate(&spec(json)).expect("a backend")
}

fn err(json: serde_json::Value) -> InvalidBackend {
    validate(&spec(json)).expect_err("an invalid backend")
}

fn secret(name: &str, key: &str) -> SecretKeyRef {
    SecretKeyRef {
        name: name.to_string(),
        key: key.to_string(),
    }
}

const BOTH: [Alpn; 2] = [Alpn::H2, Alpn::Http11];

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
        let b = ok(serde_json::json!({"baseURL": url}));
        assert_eq!((b.host.as_str(), b.port), (host, port), "{url}");
        assert_eq!(b.path_prefix, prefix, "{url}");
        assert_eq!(b.tls.is_some(), tls, "{url}");
        assert_eq!(b.auth, None, "{url}");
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
    let b = ok(serde_json::json!({"baseURL": "https://api.example.com"}));
    assert_eq!(
        b.tls,
        Some(BackendTls {
            ca: None,
            sni: None,
            alpn: BOTH.to_vec(),
            insecure_skip_verify: false,
        }),
    );
}

#[test]
fn tls_settings_are_kept() {
    let b = ok(serde_json::json!({
        "baseURL": "https://api.example.com",
        "tls": {"ca": {"name": "roots"}, "sni": "example.com", "alpn": ["http/1.1"],
                "insecureSkipVerify": true},
    }));
    assert_eq!(
        b.tls,
        Some(BackendTls {
            ca: Some("roots".to_string()),
            sni: Some("example.com".to_string()),
            alpn: vec![Alpn::Http11],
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
    let b = ok(serde_json::json!({
        "baseURL": "https://api.example.com",
        "auth": {"type": "ApiKey", "apiKey": {"secretRef": {"name": "openai", "key": "token"}}},
    }));
    assert_eq!(
        b.auth,
        Some(BackendAuth::ApiKey {
            secret: secret("openai", "token"),
            header: "authorization".to_string(),
            prefix: "Bearer ".to_string(),
        }),
    );
}

#[test]
fn an_api_key_keeps_its_header_as_written_and_an_empty_prefix() {
    let b = ok(serde_json::json!({
        "baseURL": "https://api.example.com",
        "auth": {"type": "ApiKey", "apiKey": {
            "secretRef": {"name": "anthropic", "key": "token"},
            "header": "X-Api-Key", "prefix": "",
        }},
    }));
    assert_eq!(
        b.auth,
        Some(BackendAuth::ApiKey {
            secret: secret("anthropic", "token"),
            header: "X-Api-Key".to_string(),
            prefix: String::new(),
        }),
    );
}

#[test]
fn oauth2_uses_the_basic_method_by_default() {
    let oauth2 = |method: Option<&str>| {
        let b = ok(serde_json::json!({
            "baseURL": "https://api.example.com",
            "auth": {"type": "OAuth2", "oauth2": {
                "tokenURL": "https://idp.example.com/token", "clientID": "gw",
                "clientSecretRef": {"name": "oauth", "key": "secret"},
                "scopes": ["all-apis"], "clientAuthMethod": method,
            }},
        }));
        b.auth.unwrap()
    };
    let with = |client_auth_method| BackendAuth::OAuth2 {
        token_url: "https://idp.example.com/token".to_string(),
        client_id: "gw".to_string(),
        secret: secret("oauth", "secret"),
        scopes: vec!["all-apis".to_string()],
        client_auth_method,
    };
    assert_eq!(oauth2(None), with(ClientAuthMethod::ClientSecretBasic));
    assert_eq!(
        oauth2(Some("ClientSecretBasic")),
        with(ClientAuthMethod::ClientSecretBasic)
    );
    assert_eq!(
        oauth2(Some("ClientSecretPost")),
        with(ClientAuthMethod::ClientSecretPost)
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

#[test]
fn secret_refs_gives_the_ca_and_the_credential_with_their_fields() {
    let api_key = ok(serde_json::json!({
        "baseURL": "https://api.example.com",
        "tls": {"ca": {"name": "roots"}},
        "auth": {"type": "ApiKey", "apiKey": {"secretRef": {"name": "keys", "key": "token"}}},
    }));
    assert_eq!(
        api_key.secret_refs().collect::<Vec<_>>(),
        [
            SecretRef {
                field: "tls.ca",
                name: "roots",
                key: None,
            },
            SecretRef {
                field: "auth.apiKey.secretRef",
                name: "keys",
                key: Some("token"),
            },
        ]
    );

    let oauth2 = ok(serde_json::json!({
        "baseURL": "https://api.example.com",
        "auth": {"type": "OAuth2", "oauth2": {
            "tokenURL": "https://idp.example.com/token",
            "clientID": "kinference",
            "clientSecretRef": {"name": "client", "key": "secret"},
        }},
    }));
    assert_eq!(
        oauth2.secret_refs().collect::<Vec<_>>(),
        [SecretRef {
            field: "auth.oauth2.clientSecretRef",
            name: "client",
            key: Some("secret"),
        }]
    );
}

#[test]
fn secret_refs_is_empty_for_a_backend_without_a_reference() {
    let backend = ok(serde_json::json!({"baseURL": "https://api.example.com"}));
    assert_eq!(backend.secret_refs().count(), 0);
}

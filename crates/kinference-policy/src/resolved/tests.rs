use super::*;

fn backend(tls: Option<BackendTls>, auth: Option<BackendAuth>) -> ProviderBackend {
    ProviderBackend {
        host: "api.example.com".to_string(),
        port: 443,
        path_prefix: String::new(),
        tls,
        auth,
    }
}

fn secret(name: &str, key: &str) -> SecretKeyRef {
    SecretKeyRef {
        name: name.to_string(),
        key: key.to_string(),
    }
}

#[test]
fn secret_refs_gives_the_ca_and_the_credential_with_their_fields() {
    let api_key = backend(
        Some(BackendTls {
            ca: Some("roots".to_string()),
            sni: None,
            alpn: vec![Alpn::H2],
            insecure_skip_verify: false,
        }),
        Some(BackendAuth::ApiKey {
            secret: secret("keys", "token"),
            header: "authorization".to_string(),
            prefix: "Bearer ".to_string(),
        }),
    );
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

    let oauth2 = backend(
        None,
        Some(BackendAuth::OAuth2 {
            token_url: "https://idp.example.com/token".to_string(),
            client_id: "kinference".to_string(),
            secret: secret("client", "secret"),
            scopes: Vec::new(),
            client_auth_method: ClientAuthMethod::ClientSecretBasic,
        }),
    );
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
    assert_eq!(backend(None, None).secret_refs().count(), 0);
}

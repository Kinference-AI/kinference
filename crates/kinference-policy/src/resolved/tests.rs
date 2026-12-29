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

fn ws(aliases: &[(&str, &str)]) -> ResolvedWorkerSet {
    ResolvedWorkerSet {
        name: "set-a".into(),
        namespace: "default".into(),
        labels: std::collections::BTreeMap::new(),
        pool_id: PoolId::from_raw(0),
        service_name: "svc".into(),
        kv_events_declared: false,
        aliases: aliases
            .iter()
            // Fixtures pass (canonical, upstream); the canonical becomes an
            // alias of the upstream.
            .map(|(n, u)| ModelAlias {
                name: Some(u.to_string()),
                aliases: if n == u { vec![] } else { vec![n.to_string()] },
            })
            .collect(),
    }
}

#[test]
fn an_alias_resolves_to_the_upstream_an_engine_actually_serves() {
    let d = [ws(&[("qwen-simple", "Qwen/Qwen2.5-32B-Instruct-AWQ")])];
    let got = first_served_upstream(&[&d[0]], "qwen-simple", |m| {
        m == "Qwen/Qwen2.5-32B-Instruct-AWQ"
    });
    assert_eq!(got.as_deref(), Some("Qwen/Qwen2.5-32B-Instruct-AWQ"));
}

/// A declared alias whose upstream nothing serves is not rewritten.
#[test]
fn an_alias_whose_upstream_is_unserved_does_not_resolve() {
    let d = [ws(&[("qwen-simple", "Qwen/Qwen2.5-32B-Instruct-AWQ")])];
    assert_eq!(
        first_served_upstream(&[&d[0]], "qwen-simple", |_| false),
        None
    );
}

/// The canonical name itself, which `upstreams_for` appends, is never
/// returned.
#[test]
fn the_canonical_name_is_never_returned_as_its_own_upstream() {
    let d = [ws(&[])];
    assert_eq!(
        first_served_upstream(&[&d[0]], "some-model", |_| true),
        None
    );
}

/// Two upstream models sharing one alias resolve to one fixed choice, not
/// candidates the policy ranks.
#[test]
fn several_upstreams_take_the_first_that_is_served() {
    let d = [ws(&[("bar", "llama-70B"), ("bar", "llama-70B-FP8")])];
    // Only the FP8 build is up, so the first declared one is skipped: first
    // served, not first declared.
    assert_eq!(
        first_served_upstream(&[&d[0]], "bar", |m| m == "llama-70B-FP8").as_deref(),
        Some("llama-70B-FP8")
    );
    // Both up: the earlier alias wins, deterministically.
    assert_eq!(
        first_served_upstream(&[&d[0]], "bar", |_| true).as_deref(),
        Some("llama-70B")
    );
}

/// Aliases live per worker set, so a pool spanning several sets searches all
/// of them.
#[test]
fn aliases_on_a_later_destination_are_found() {
    let d = [ws(&[]), ws(&[("short", "vendor/long-name")])];
    assert_eq!(
        first_served_upstream(&[&d[0], &d[1]], "short", |m| m == "vendor/long-name").as_deref(),
        Some("vendor/long-name")
    );
}

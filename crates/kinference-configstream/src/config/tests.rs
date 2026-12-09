use super::*;

fn listener(name: &str, port: u16, hostname: Option<&str>) -> ListenerEntry {
    ListenerEntry {
        name: name.to_string(),
        port: NonZeroU16::new(port).unwrap(),
        hostname: hostname.map(str::to_string),
        tls: None,
        pool: "prod/chat".to_string(),
    }
}

fn gateway(name: &str, listeners: Vec<ListenerEntry>) -> GatewayEntry {
    GatewayEntry {
        name: name.to_string(),
        listeners,
    }
}

fn selector() -> SelectorConfig {
    SelectorConfig {
        service: "kinference.kinference.svc:50051".to_string(),
    }
}

fn tls_listener(name: &str, port: u16, refs: &[&str]) -> ListenerEntry {
    ListenerEntry {
        tls: Some(ListenerTlsEntry {
            certificate_refs: refs.iter().map(|r| (*r).to_string()).collect(),
        }),
        ..listener(name, port, Some("llm.example.com"))
    }
}

/// Validates `gateways` with `edge` under `secret_namespaces`.
fn validate(gateways: Vec<GatewayEntry>) -> Result<(), Error> {
    GatewayConfig {
        selector: selector(),
        secret_namespaces: vec!["edge".to_string()],
        gateways,
        ..GatewayConfig::default()
    }
    .validate()
}

#[test]
fn an_empty_selector_service_is_rejected() {
    for service in ["", "  "] {
        let cfg = GatewayConfig {
            selector: SelectorConfig {
                service: service.to_string(),
            },
            ..GatewayConfig::default()
        };
        assert_eq!(cfg.validate(), Err(Error::SelectorService));
    }
}

#[test]
fn an_empty_or_repeated_secret_namespace_is_rejected() {
    for (namespaces, bad) in [(vec!["edge", ""], ""), (vec!["edge", "edge"], "edge")] {
        let cfg = GatewayConfig {
            selector: selector(),
            secret_namespaces: namespaces.into_iter().map(str::to_string).collect(),
            ..GatewayConfig::default()
        };
        assert_eq!(cfg.validate(), Err(Error::SecretNamespace(bad.to_string())),);
    }
}

fn at(listener: &str) -> ListenerRef {
    ListenerRef {
        gateway: "edge/llm".to_string(),
        listener: listener.to_string(),
    }
}

#[test]
fn listeners_that_share_a_port_with_distinct_hostnames_are_accepted() {
    validate(vec![gateway(
        "edge/llm",
        vec![
            listener("a", 8080, Some("a.example.com")),
            listener("b", 8080, Some("b.example.com")),
            listener("any", 8080, None),
        ],
    )])
    .unwrap();
}

#[test]
fn two_gateways_may_use_the_same_port_and_hostname() {
    validate(vec![
        gateway("edge/llm", vec![listener("http", 8080, None)]),
        gateway("edge/batch", vec![listener("http", 8080, None)]),
    ])
    .unwrap();
}

#[test]
fn a_malformed_gateway_name_is_rejected() {
    for name in ["llm", "/llm", "edge/"] {
        assert_eq!(
            validate(vec![gateway(name, vec![])]),
            Err(Error::GatewayName(name.to_string())),
        );
    }
}

#[test]
fn a_duplicate_gateway_name_is_rejected() {
    assert_eq!(
        validate(vec![
            gateway("edge/llm", vec![]),
            gateway("edge/llm", vec![])
        ]),
        Err(Error::DuplicateGateway("edge/llm".to_string())),
    );
}

#[test]
fn an_empty_or_a_repeated_listener_name_is_rejected() {
    assert_eq!(
        validate(vec![gateway("edge/llm", vec![listener("", 8080, None)])]),
        Err(Error::ListenerName(at(""))),
    );
    assert_eq!(
        validate(vec![gateway(
            "edge/llm",
            vec![listener("http", 8080, None), listener("http", 8081, None)],
        )]),
        Err(Error::ListenerName(at("http"))),
    );
}

#[test]
fn a_hostname_that_is_not_a_dns_name_is_rejected() {
    for hostname in [
        "",
        "llm.example.com:8080",
        "http://llm.example.com",
        "llm.example.com.",
        "llm..example.com",
        "-llm.example.com",
        "*",
        "llm.*.example.com",
    ] {
        assert_eq!(
            validate(vec![gateway(
                "edge/llm",
                vec![listener("http", 8080, Some(hostname))],
            )]),
            Err(Error::Hostname(at("http"))),
            "{hostname:?}",
        );
    }
}

#[test]
fn a_wildcard_hostname_is_accepted() {
    validate(vec![gateway(
        "edge/llm",
        vec![listener("http", 8080, Some("*.example.com"))],
    )])
    .unwrap();
}

#[test]
fn a_repeated_hostname_on_one_port_is_rejected() {
    for hostname in [Some("a.example.com"), None] {
        assert_eq!(
            validate(vec![gateway(
                "edge/llm",
                vec![listener("a", 8080, hostname), listener("b", 8080, hostname)],
            )]),
            Err(Error::HostnameConflict(at("b"))),
        );
    }
}

#[test]
fn hostnames_that_differ_only_in_case_conflict() {
    assert_eq!(
        validate(vec![gateway(
            "edge/llm",
            vec![
                listener("a", 8080, Some("LLM.example.com")),
                listener("b", 8080, Some("llm.example.com")),
            ],
        )]),
        Err(Error::HostnameConflict(at("b"))),
    );
}

#[test]
fn a_listener_with_tls_is_accepted() {
    validate(vec![gateway(
        "edge/llm",
        vec![
            tls_listener("https", 443, &["edge/llm-cert", "edge/other-cert"]),
            listener("http", 8080, Some("llm.example.com")),
        ],
    )])
    .expect("valid");
}

#[test]
fn a_tls_without_a_certificate_ref_is_rejected() {
    assert_eq!(
        validate(vec![gateway(
            "edge/llm",
            vec![tls_listener("https", 443, &[])],
        )]),
        Err(Error::CertificateRefs(at("https"))),
    );
}

#[test]
fn a_malformed_certificate_ref_is_rejected() {
    for reference in ["llm-cert", "edge/", "/llm-cert"] {
        assert_eq!(
            validate(vec![gateway(
                "edge/llm",
                vec![tls_listener("https", 443, &[reference])],
            )]),
            Err(Error::CertificateRef {
                at: at("https"),
                reference: reference.to_string(),
            }),
        );
    }
}

#[test]
fn a_certificate_ref_outside_the_secret_namespaces_is_rejected() {
    assert_eq!(
        validate(vec![gateway(
            "edge/llm",
            vec![tls_listener(
                "https",
                443,
                &["edge/llm-cert", "prod/llm-cert"]
            )],
        )]),
        Err(Error::UnlistedSecretNamespace {
            at: at("https"),
            namespace: "prod".to_string(),
        }),
    );
}

#[test]
fn listeners_on_one_port_that_differ_in_tls_are_rejected() {
    let cleartext = || listener("http", 443, Some("a.example.com"));
    let tls = || tls_listener("https", 443, &["edge/llm-cert"]);
    assert_eq!(
        validate(vec![gateway("edge/llm", vec![cleartext(), tls()])]),
        Err(Error::ProtocolConflict(at("https"))),
    );
    assert_eq!(
        validate(vec![gateway("edge/llm", vec![tls(), cleartext()])]),
        Err(Error::ProtocolConflict(at("http"))),
    );
}

#[test]
fn a_malformed_pool_is_rejected() {
    let mut l = listener("http", 8080, None);
    l.pool = "chat".to_string();
    assert_eq!(
        validate(vec![gateway("edge/llm", vec![l])]),
        Err(Error::PoolName {
            at: at("http"),
            pool: "chat".to_string(),
        }),
    );
}

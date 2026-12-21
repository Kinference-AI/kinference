use super::*;

fn hold(picks: &Arc<Picks>, max_total: u64) -> Hold {
    Hold {
        picks: Arc::clone(picks),
        bytes: 0,
        max_total,
    }
}

/// A hold counts against the total of all requests, and gives its bytes
/// back on release and on drop.
#[test]
fn a_hold_returns_its_bytes() {
    let picks = Arc::new(Picks::default());
    let mut first = hold(&picks, 10);
    let mut second = hold(&picks, 10);

    assert!(first.add(6));
    assert!(second.add(4));
    assert!(!second.add(1));
    assert_eq!(picks.held(), 11);

    second.release();
    second.release();
    assert_eq!(picks.held(), 6);
    drop(first);
    assert_eq!(picks.held(), 0);
}

#[test]
fn the_path_names_the_api_call() {
    for (path, api_call) in [
        ("/v1/chat/completions", ApiCall::ChatCompletions),
        ("/v1/messages", ApiCall::Messages),
        ("/prefix/v1/messages", ApiCall::Messages),
        ("/v1/messages/count_tokens", ApiCall::MessagesCountTokens),
        ("/anything/else", ApiCall::ChatCompletions),
    ] {
        assert_eq!(api_call_of(path), api_call, "{path}");
    }
}

fn head(uri: &str) -> http::request::Parts {
    http::Request::builder()
        .uri(uri)
        .body(())
        .unwrap()
        .into_parts()
        .0
}

/// A provider's path replaces the path and the query, and an empty path
/// keeps both.
#[test]
fn a_providers_path_replaces_the_request_line() {
    let mut parts = head("http://gw.example/v1/chat/completions?beta=1");
    dispatch_on(&mut parts, "").unwrap();
    assert_eq!(
        parts.uri,
        "http://gw.example/v1/chat/completions?beta=1"
            .parse::<Uri>()
            .unwrap()
    );

    dispatch_on(&mut parts, "/serving/chat?api=2").unwrap();
    assert_eq!(
        parts.uri,
        "http://gw.example/serving/chat?api=2"
            .parse::<Uri>()
            .unwrap()
    );

    assert!(dispatch_on(&mut parts, "serving/chat").is_err());
}

/// A provider's target names the provider of the pick.
#[test]
fn a_provider_target_names_the_provider() {
    let pick = ProviderPick {
        provider: kinference_policy::engine::ObjectKey::new("infra", "vendor"),
        backend_key: "provider/infra/vendor".into(),
        path: None,
        upstream_model: "vendor/big".into(),
        canonical_model: "big".into(),
    };
    let Target::Provider { namespace, name } = provider_target(&pick) else {
        panic!("a provider pick targets a provider");
    };
    assert_eq!((namespace.as_str(), name.as_str()), ("infra", "vendor"));
}

/// A worker's target is the address of the pick, and anything else fails.
#[test]
fn a_worker_target_is_the_picked_address() {
    let Target::Worker { addr } = worker_target("10.0.0.7:8000").unwrap() else {
        panic!("a worker pick targets a worker");
    };
    assert_eq!(addr, "10.0.0.7:8000".parse().unwrap());

    assert!(worker_target("worker.example:8000").is_err());
}

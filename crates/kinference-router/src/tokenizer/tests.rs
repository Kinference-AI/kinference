use std::path::Path;

use super::*;
use crate::tokenizer::local::LocalTokenizeConfig;
use crate::tokenizer::test_support::{
    FakeRender, Render, WORDLEVEL_CHAT_TEMPLATE, exposition, mount_wordlevel, request,
    router_metrics, worker,
};

/// Every backend over a mount holding model `m`, and the registry the
/// dispatcher's metrics land in.
fn by_mode(dir: &Path) -> (ByMode, prometheus::Registry) {
    mount_wordlevel(dir, "m", Some(WORDLEVEL_CHAT_TEMPLATE));
    let (registry, prom) = router_metrics();
    let http = Arc::new(HttpRender::new(16, Arc::new(MetricsRegistry::new())).expect("http"));
    let config = LocalTokenizeConfig {
        mount_dir: Some(dir.to_path_buf()),
        warmup: false,
        hub_token: None,
    };
    let local = Arc::new(LocalTokenizer::new(config, http.clone(), prom.clone()).expect("local"));
    let compare = Arc::new(Compare::new(http.clone(), local.clone(), prom.clone()));
    (ByMode::new(http, local, compare, prom), registry)
}

fn raw() -> TokenizeInput {
    TokenizeInput::Raw("hello world".into())
}

/// Render mode goes to `/render`; the call is timed and no path is counted.
#[tokio::test]
async fn render_mode_renders() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (tokenizer, registry) = by_mode(dir.path());
    let fake = FakeRender::start(Render::Tokens(vec![1])).await;
    let workers = [(
        1,
        worker("m", "10.0.0.1:8000", true, Some(fake.base().to_string())),
    )];

    let out = tokenizer.tokenize(request(&workers, "m", raw())).await;
    assert_eq!(out, TokenizeOutcome::Ok(vec![1]));
    let out = exposition(&registry);
    assert!(
        out.contains(r#"kinference_tokenize_duration_ms_count{api="chat_completions"} 1"#),
        "{out}"
    );
    for path in ["local", "http_fallback", "unavailable"] {
        assert!(
            out.contains(&format!(
                r#"kinference_tokenize_total{{api="chat_completions",path="{path}"}} 0"#
            )),
            "{out}"
        );
    }
}

/// An unavailable outcome is counted once, and still timed.
#[tokio::test]
async fn an_unavailable_outcome_is_counted_once() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (tokenizer, registry) = by_mode(dir.path());
    let workers = [(1, worker("m", "10.0.0.1:8000", true, None))];

    let out = tokenizer.tokenize(request(&workers, "m", raw())).await;
    assert!(
        matches!(out, TokenizeOutcome::Unavailable { .. }),
        "{out:?}"
    );
    let out = exposition(&registry);
    assert!(
        out.contains(r#"kinference_tokenize_total{api="chat_completions",path="unavailable"} 1"#),
        "{out}"
    );
    assert!(
        out.contains(r#"kinference_tokenize_duration_ms_count{api="chat_completions"} 1"#),
        "{out}"
    );
}

/// Local mode tokenizes in process.
#[tokio::test]
async fn local_mode_uses_the_local_backend() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (tokenizer, registry) = by_mode(dir.path());
    let mut req = request(&[], "m", raw());
    req.mode = TokenizeMode::Local;

    let out = tokenizer.tokenize(req).await;
    assert_eq!(out, TokenizeOutcome::Ok(vec![99, 0, 1]));
    let out = exposition(&registry);
    assert!(
        out.contains(r#"kinference_tokenize_total{api="chat_completions",path="local"} 1"#),
        "{out}"
    );
    assert!(
        out.contains(r#"kinference_tokenize_duration_ms_count{api="chat_completions"} 1"#),
        "{out}"
    );
}

/// Compare mode returns what `/render` said.
#[tokio::test]
async fn compare_mode_returns_render() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (tokenizer, _) = by_mode(dir.path());
    let fake = FakeRender::start(Render::Tokens(vec![5])).await;
    let workers = [(
        1,
        worker("m", "10.0.0.1:8000", true, Some(fake.base().to_string())),
    )];
    let mut req = request(&workers, "m", raw());
    req.mode = TokenizeMode::Compare;

    let out = tokenizer.tokenize(req).await;
    assert_eq!(out, TokenizeOutcome::Ok(vec![5]));
}

static MESSAGES_BODY: bytes::Bytes =
    bytes::Bytes::from_static(br#"{"model":"m","max_tokens":8,"messages":[]}"#);

/// A Messages request for model `m` with `MESSAGES_BODY` as the raw body.
fn messages_request(workers: &[(u64, WorkerEntry)]) -> TokenizeRequest<'_> {
    let mut req = request(workers, "m", raw());
    req.api_call = ApiCall::Messages;
    req.raw_body = Some(&MESSAGES_BODY);
    req
}

/// A Messages request posts the raw body to `/v1/messages/render` on a
/// worker, in every mode.
#[tokio::test]
async fn a_messages_request_renders_in_every_mode() {
    for mode in [
        TokenizeMode::Render,
        TokenizeMode::Local,
        TokenizeMode::Compare,
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let (tokenizer, registry) = by_mode(dir.path());
        let fake = FakeRender::start(Render::Tokens(vec![7])).await;
        let workers = [(
            1,
            worker("m", "10.0.0.1:8000", true, Some(fake.base().to_string())),
        )];
        let mut req = messages_request(&workers);
        req.mode = mode;

        let out = tokenizer.tokenize(req).await;
        assert_eq!(out, TokenizeOutcome::Ok(vec![7]), "{mode:?}");
        let seen = fake.requests();
        assert_eq!(seen.len(), 1, "{mode:?}");
        assert_eq!(seen[0].path, "/v1/messages/render", "{mode:?}");
        assert_eq!(seen[0].body, MESSAGES_BODY, "{mode:?}");
        let out = exposition(&registry);
        assert!(
            out.contains(r#"kinference_tokenize_total{api="messages",path="local"} 0"#),
            "{mode:?}: {out}"
        );
        assert!(
            out.contains(r#"kinference_tokenize_duration_ms_count{api="messages"} 1"#),
            "{mode:?}: {out}"
        );
        // A comparison would run in a background task.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let out = exposition(&registry);
        assert!(
            !out.lines().any(|l| {
                l.starts_with("kinference_tokenize_compare_total{") && !l.ends_with(" 0")
            }),
            "{mode:?}: {out}"
        );
    }
}

/// With `render_base_url`, a Messages request renders at the base URL plus
/// `/v1/messages/render`.
#[tokio::test]
async fn a_messages_request_renders_at_the_base_url() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (tokenizer, _) = by_mode(dir.path());
    let fake = FakeRender::start(Render::Tokens(vec![7])).await;
    let base = format!("{}/", fake.base());
    let mut req = messages_request(&[]);
    req.render_base_url = Some(&base);

    let out = tokenizer.tokenize(req).await;
    assert_eq!(out, TokenizeOutcome::Ok(vec![7]));
    let seen = fake.requests();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].path, "/v1/messages/render");
    assert_eq!(seen[0].body, MESSAGES_BODY);
}

/// A Messages request without a raw body is unavailable and calls nothing.
#[tokio::test]
async fn a_messages_request_without_a_body_is_unavailable() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (tokenizer, _) = by_mode(dir.path());
    let fake = FakeRender::start(Render::Tokens(vec![7])).await;
    let workers = [(
        1,
        worker("m", "10.0.0.1:8000", true, Some(fake.base().to_string())),
    )];
    let mut req = messages_request(&workers);
    req.raw_body = None;

    let out = tokenizer.tokenize(req).await;
    assert!(
        matches!(out, TokenizeOutcome::Unavailable { attempts: 0, .. }),
        "{out:?}"
    );
    assert_eq!(fake.calls(), 0);
}

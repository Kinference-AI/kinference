use super::*;
use crate::service::test_support::{ServiceBuilder, TestService};
use kinference_policy::ApiCall;

const CHAT_BODY: &[u8] = br#"{"model":"qwen","messages":[{"role":"user","content":"hi"}]}"#;

/// A `pick` of a chat body as `api_call`, against one worker of `qwen`.
async fn pick_as(api_call: ApiCall) -> (TestService, PickResult) {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .without_policy()
        .build()
        .await;
    let result = t
        .svc
        .pick(PickArgs {
            body: CHAT_BODY,
            client_request_id: None,
            qos: Qos::Interactive,
            api_call,
            pool: None,
            tenant: "",
        })
        .await;
    (t, result)
}

fn response_id(result: &PickResult) -> u64 {
    match result {
        PickResult::Worker { response_id, .. } => *response_id,
        other => panic!("a worker pick, got {other:?}"),
    }
}

/// `pick` counts each pick under its API call.
#[tokio::test]
async fn a_pick_is_counted_under_its_api_call() {
    for (api_call, label) in [
        (ApiCall::ChatCompletions, "chat_completions"),
        (ApiCall::Messages, "messages"),
        (ApiCall::MessagesCountTokens, "messages_count_tokens"),
    ] {
        let (t, result) = pick_as(api_call).await;
        assert_ne!(response_id(&result), 0);
        let out = t.metrics();
        for family in [
            "kinference_picks_total",
            "kinference_pick_duration_ms_count",
        ] {
            let line = format!(r#"{family}{{api="{label}",outcome="ok"}} 1"#);
            assert!(out.contains(&line), "missing {line}:\n{out}");
        }
    }
}

/// A token-count pick holds no in-flight state, and its first token finds
/// no record.
#[tokio::test]
async fn a_token_count_pick_leaves_no_inflight_state() {
    let (t, result) = pick_as(ApiCall::MessagesCountTokens).await;
    assert_eq!(t.render_calls(), 0);
    assert_eq!(t.pools[0].inflight.get("10.0.0.1:8000"), 0);
    let known = t
        .svc
        .first_token(response_id(&result), Duration::from_millis(40), 200);
    assert!(!known);
}

/// `abort` releases the pick once, and counts each call under its reason.
#[tokio::test]
async fn an_abort_releases_the_pick_once() {
    let (t, result) = pick_as(ApiCall::ChatCompletions).await;
    let id = response_id(&result);
    assert_eq!(t.pools[0].inflight.get("10.0.0.1:8000"), 1);
    let reason = AbortReason {
        kind: AbortKind::NotDispatched,
        detail: "",
    };
    assert!(t.svc.abort(id, reason));
    assert_eq!(t.pools[0].inflight.get("10.0.0.1:8000"), 0);
    assert!(!t.svc.abort(id, reason), "a second abort finds nothing");
    let line = r#"kinference_body_aborted_total{reason="not_dispatched"} 2"#;
    let out = t.metrics();
    assert!(out.contains(line), "missing {line}:\n{out}");
}

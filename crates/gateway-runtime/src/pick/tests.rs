use gateway_state::Store;
use prometheus::Encoder;

use crate::Gateway;

use super::*;

fn settings() -> PickSettings {
    PickSettings {
        tokenizer_mount_dir: None,
        tokenizer_warmup: false,
        render_pool_max_idle_per_host: None,
        body_max_request_bytes: 1 << 20,
        body_max_total_bytes: 1 << 30,
        tenant_labels: TenantLabels::None,
        observation_ttl: Duration::from_secs(600),
    }
}

fn exposition(registry: &prometheus::Registry) -> String {
    let mut out = Vec::new();
    prometheus::TextEncoder::new()
        .encode(&registry.gather(), &mut out)
        .unwrap();
    String::from_utf8(out).unwrap()
}

const PICKS_AT_ZERO: &str = "kinference_picks_total{api=\"chat_completions\",outcome=\"ok\"} 0";

/// `with_picks` starts the router over an empty store, and the router's
/// families then show in the registry at zero.
#[tokio::test]
async fn with_picks_starts_the_router_before_any_state_arrives() {
    let registry = prometheus::Registry::new();
    let gateway = Gateway::new(Store::new())
        .with_picks(PickRuntime {
            registry: registry.clone(),
            hub_token: None,
            settings: settings(),
        })
        .expect("the router starts");

    assert!(gateway.picked.router().is_some());
    assert!(exposition(&registry).contains(PICKS_AT_ZERO));
}

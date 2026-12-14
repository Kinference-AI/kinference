use prometheus::Encoder;

use super::*;

fn settings() -> PickSettings {
    PickSettings {
        tokenizer_mount_dir: None,
        tokenizer_warmup: false,
        render_pool_max_idle_per_host: None,
        body_max_request_bytes: 1 << 20,
        body_max_total_bytes: 1 << 30,
        tenant_header: None,
        tenant_labels: TenantLabels::None,
        observation_ttl_secs: 600,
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

/// The router starts at the first pick settings, and its families then
/// show in the registry at zero.
#[tokio::test]
async fn the_router_starts_at_the_first_pick_settings() {
    let store = Store::new();
    let registry = prometheus::Registry::new();
    let (_signal, watch) = drain::channel();
    spawn(
        &store,
        PickRuntime {
            registry: registry.clone(),
            hub_token: None,
        },
        Arc::default(),
        watch,
    );

    tokio::task::yield_now().await;
    assert!(!exposition(&registry).contains("kinference_picks_total"));

    store.set_pick_settings(Some(settings()));
    tokio::time::timeout(Duration::from_secs(5), async {
        while !exposition(&registry).contains(PICKS_AT_ZERO) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the pick's families appear");
}

/// Only a setting that the router reads at its start counts as changed.
#[test]
fn a_body_limit_is_not_fixed_at_start() {
    let old = settings();
    let mut new = settings();
    new.body_max_request_bytes = 1;
    new.tenant_header = Some("x-tenant".into());
    assert!(fixed_at_start(&old, &new).is_empty());

    new.observation_ttl_secs = 30;
    new.tenant_labels = TenantLabels::All;
    assert_eq!(
        fixed_at_start(&old, &new),
        ["tenant_labels", "observation_ttl_secs"]
    );
}

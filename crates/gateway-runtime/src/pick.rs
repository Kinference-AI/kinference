//! The router of the Kinference crates in this process. It starts once,
//! from the settings that the binary passes, and it runs until the
//! gateway stops.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use gateway_state::FleetView;
use kinference_policy::provider_health::ProviderHealthStore;
use kinference_router::metrics::MetricsConfig;
pub use kinference_router::metrics::TenantLabels;
use kinference_router::service::{KinferenceService, PolicyHandles, RouterConfig};
use kinference_router::tokenizer::TokenizeConfig;
use kinference_router::tokenizer::local::LocalTokenizeConfig;
use tokio_util::sync::CancellationToken;

/// The settings of the pick, fixed for the life of the process.
#[derive(Debug, Clone)]
pub struct PickSettings {
    /// Holds `{dir}/{model_name}/{tokenizer,tokenizer_config}.json`.
    pub tokenizer_mount_dir: Option<PathBuf>,
    pub tokenizer_warmup: bool,
    /// `None` means the router's default.
    pub render_pool_max_idle_per_host: Option<usize>,
    /// The largest request body that a pick buffers.
    pub body_max_request_bytes: u64,
    /// The most bytes that the buffered bodies of all requests hold.
    pub body_max_total_bytes: u64,
    pub tenant_labels: TenantLabels,
    /// How long a pick waits for its report.
    pub observation_ttl: Duration,
}

/// What the binary hands to the runtime so that it can pick in process.
pub struct PickRuntime {
    /// The process's one registry of the `kinference_` families.
    pub registry: prometheus::Registry,
    /// Bearer token for tokenizer files of gated models on the Hub.
    pub hub_token: Option<String>,
    pub settings: PickSettings,
}

/// What the request path reads of the pick.
#[derive(Default)]
pub(crate) struct Picks {
    router: Option<Arc<KinferenceService>>,
    pub(crate) body_max_request_bytes: u64,
    pub(crate) body_max_total_bytes: u64,
    /// The bytes of the request bodies that routes with a pool reference
    /// hold right now.
    buffered: AtomicU64,
}

impl Picks {
    /// `None` when the gateway runs without picks.
    pub(crate) fn router(&self) -> Option<&Arc<KinferenceService>> {
        self.router.as_ref()
    }

    /// Count `bytes` more, and return the new total.
    pub(crate) fn hold(&self, bytes: u64) -> u64 {
        self.buffered.fetch_add(bytes, Ordering::Relaxed) + bytes
    }

    pub(crate) fn release(&self, bytes: u64) {
        self.buffered.fetch_sub(bytes, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn held(&self) -> u64 {
        self.buffered.load(Ordering::Relaxed)
    }
}

/// Start the router over `fleet`. The router's sweeps stop at `cancel`.
/// Needs a Tokio runtime.
pub(crate) fn start(
    fleet: &FleetView,
    picks: PickRuntime,
    cancel: CancellationToken,
) -> Result<Picks, kinference_router::Error> {
    let PickRuntime {
        registry,
        hub_token,
        settings,
    } = picks;
    let config = RouterConfig {
        tokenize: TokenizeConfig {
            pool_max_idle_per_host: settings.render_pool_max_idle_per_host,
            local: LocalTokenizeConfig {
                mount_dir: settings.tokenizer_mount_dir,
                warmup: settings.tokenizer_warmup,
                hub_token,
            },
        },
        metrics: MetricsConfig {
            tenant_labels: settings.tenant_labels,
        },
        observation_ttl: settings.observation_ttl,
    };
    let policy = PolicyHandles {
        store: Some(fleet.policy.clone()),
        provider_health: Arc::new(ProviderHealthStore::new()),
    };
    let router =
        KinferenceService::start(config, fleet.handles.clone(), policy, &registry, cancel)?;
    tracing::info!("router started");
    Ok(Picks {
        router: Some(router),
        body_max_request_bytes: settings.body_max_request_bytes,
        body_max_total_bytes: settings.body_max_total_bytes,
        buffered: AtomicU64::new(0),
    })
}

#[cfg(test)]
mod tests;

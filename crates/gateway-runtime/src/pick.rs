//! The router of the Kinference crates in this process. It starts when the
//! first pick settings arrive on the config stream, and it runs until the
//! drain. The tokenizer, the tenant labels and the lifetime of an
//! observation are fixed at that start.

use std::error::Error as StdError;
use std::path::PathBuf;
use std::pin::pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use gateway_state::{FleetView, PickSettings, Store, TenantLabels};
use kinference_policy::provider_health::ProviderHealthStore;
use kinference_router::body_store::BodyLimits;
use kinference_router::metrics::{MetricsConfig, TenantLabels as RouterTenantLabels};
use kinference_router::service::{KinferenceService, PolicyHandles, RouterConfig};
use kinference_router::tokenizer::TokenizeConfig;
use kinference_router::tokenizer::local::LocalTokenizeConfig;
use tokio_util::sync::CancellationToken;

use crate::drain;

/// What the binary hands to the runtime so that it can pick in process.
pub struct PickRuntime {
    /// The process's one registry of the `kinference_` families.
    pub registry: prometheus::Registry,
    /// Bearer token for tokenizer files of gated models on the Hub.
    pub hub_token: Option<String>,
}

/// What the request path shares with the task that starts the router.
#[derive(Default)]
pub(crate) struct Picks {
    router: OnceLock<Arc<KinferenceService>>,
    /// The bytes of the request bodies that routes with a pool reference
    /// hold right now.
    buffered: AtomicU64,
}

impl Picks {
    /// `None` until the first pick settings arrived and the router started.
    pub(crate) fn router(&self) -> Option<&Arc<KinferenceService>> {
        self.router.get()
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

/// The router's body store holds nothing in this process, so its timers
/// only need a value.
const UNUSED_BODY_TTL: Duration = Duration::from_secs(60);

/// Start the router at the first pick settings, and put it into `shared`.
/// The router's sweeps stop at `drain`.
pub(crate) fn spawn(store: &Store, picks: PickRuntime, shared: Arc<Picks>, drain: drain::Watch) {
    let fleet = store.fleet().clone();
    tokio::spawn(async move {
        let cancel = CancellationToken::new();
        let _stop_router = cancel.clone().drop_guard();
        let mut stop = pin!(drain.signaled());
        let mut settings = fleet.pick_settings.clone();

        let started_with = loop {
            if let Some(first) = settings.borrow_and_update().clone() {
                break first;
            }
            tokio::select! {
                _release = &mut stop => return,
                changed = settings.changed() => if changed.is_err() {
                    return;
                },
            }
        };
        match start(&fleet, &picks, &started_with, cancel.clone()) {
            Ok(router) => {
                tracing::info!("router started");
                // This task is the only writer.
                let _ = shared.router.set(router);
            }
            Err(err) => {
                tracing::error!(error = &err as &dyn StdError, "router start failed");
            }
        }

        let mut warned = false;
        loop {
            tokio::select! {
                _release = &mut stop => return,
                changed = settings.changed() => if changed.is_err() {
                    let _release = stop.await;
                    return;
                },
            }
            let Some(now) = settings.borrow_and_update().clone() else {
                continue;
            };
            let changed = fixed_at_start(&started_with, &now);
            if !warned && !changed.is_empty() {
                warned = true;
                tracing::warn!(
                    settings = changed.join(","),
                    "pick settings changed, restart gatewayd to apply"
                );
            }
        }
    });
}

fn start(
    fleet: &FleetView,
    picks: &PickRuntime,
    settings: &PickSettings,
    cancel: CancellationToken,
) -> Result<Arc<KinferenceService>, kinference_router::Error> {
    let config = RouterConfig {
        tokenize: TokenizeConfig {
            pool_max_idle_per_host: settings.render_pool_max_idle_per_host.map(|n| n as usize),
            local: LocalTokenizeConfig {
                mount_dir: settings.tokenizer_mount_dir.as_ref().map(PathBuf::from),
                warmup: settings.tokenizer_warmup,
                hub_token: picks.hub_token.clone(),
            },
        },
        metrics: MetricsConfig {
            tenant_labels: match &settings.tenant_labels {
                TenantLabels::None => RouterTenantLabels::None,
                TenantLabels::All => RouterTenantLabels::All,
                TenantLabels::Allow(tenants) => RouterTenantLabels::Allow(tenants.clone()),
            },
        },
        bodies: BodyLimits {
            max_total_bytes: settings.body_max_total_bytes,
            max_request_bytes: settings.body_max_request_bytes,
            ttl: UNUSED_BODY_TTL,
            idle_timeout: UNUSED_BODY_TTL,
        },
        observation_ttl: Duration::from_secs(settings.observation_ttl_secs),
    };
    let policy = PolicyHandles {
        store: Some(fleet.policy.clone()),
        provider_health: Arc::new(ProviderHealthStore::new()),
    };
    KinferenceService::start(
        config,
        fleet.handles.clone(),
        policy,
        &picks.registry,
        cancel,
    )
}

/// The settings that differ between `old` and `new` and that the router
/// reads only when it starts.
fn fixed_at_start(old: &PickSettings, new: &PickSettings) -> Vec<&'static str> {
    let mut changed = Vec::new();
    if old.tokenizer_mount_dir != new.tokenizer_mount_dir {
        changed.push("tokenizer_mount_dir");
    }
    if old.tokenizer_warmup != new.tokenizer_warmup {
        changed.push("tokenizer_warmup");
    }
    if old.render_pool_max_idle_per_host != new.render_pool_max_idle_per_host {
        changed.push("render_pool_max_idle_per_host");
    }
    if old.tenant_labels != new.tenant_labels {
        changed.push("tenant_labels");
    }
    if old.observation_ttl_secs != new.observation_ttl_secs {
        changed.push("observation_ttl_secs");
    }
    changed
}

#[cfg(test)]
mod tests;

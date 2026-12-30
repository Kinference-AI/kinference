use std::error::Error as StdError;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::Context;
use clap::{ArgAction, Parser, ValueEnum};
use gateway_runtime::{PickSettings, TenantLabels};
use tokio::sync::watch;

mod admin;
mod openmetrics;

#[derive(Parser)]
#[command(version, about = "HTTP gateway daemon")]
struct Args {
    /// gRPC endpoint of the control plane that serves the config.
    #[arg(long)]
    control_plane: String,

    /// The name of this gatewayd in the control plane's log, such as
    /// "{namespace}/{deployment}".
    #[arg(long)]
    client_id: String,

    /// Address that gatewayd serves requests on.
    #[arg(long, default_value = "0.0.0.0:8080")]
    listen_addr: SocketAddr,

    /// Admin HTTP listen address (readiness endpoint). No admin
    /// server when unset.
    #[arg(long)]
    admin_addr: Option<SocketAddr>,

    /// Seconds in-flight connections get to finish after shutdown
    /// starts. Sized under the default Kubernetes
    /// termination grace period (30s) so draining beats the SIGKILL.
    #[arg(long, default_value_t = 25)]
    drain_grace: u64,

    /// Log output format: text for humans, json for log pipelines.
    #[arg(long, value_enum, default_value_t = LogFormat::Text)]
    log_format: LogFormat,

    /// Ceiling on one request body that gatewayd buffers for the pick,
    /// in KB of 1024 bytes.
    #[arg(long, default_value_t = 8 * 1024)]
    body_max_request_kb: u64,

    /// Ceiling on the request bodies that gatewayd buffers for the pick
    /// at one time, in KB of 1024 bytes. Keep it well under the memory
    /// limit.
    #[arg(long, default_value_t = 256 * 1024)]
    body_max_total_kb: u64,

    /// Directory that holds
    /// `{dir}/{model_name}/{tokenizer,tokenizer_config}.json`. Without
    /// it, the local tokenizer fetches from the Hub.
    #[arg(long)]
    tokenizer_mount_dir: Option<PathBuf>,

    /// Load the tokenizer of a newly discovered model in the background
    /// instead of on the first request.
    #[arg(long, action = ArgAction::Set, default_value_t = true)]
    tokenizer_warmup: bool,

    /// Idle keep-alive connections per render host. 16 when unset.
    #[arg(long)]
    render_pool_max_idle_per_host: Option<usize>,

    /// Which tenants get their own `tenant` label value: `none`, `all`,
    /// or a comma-separated list. `all` is unbounded.
    #[arg(long, default_value = "none", value_parser = parse_tenant_labels)]
    tenant_labels: TenantLabels,

    /// Seconds that a pick's in-flight bookkeeping waits for the report.
    /// Must exceed the worst-case full response time.
    #[arg(long, default_value_t = 600)]
    observation_ttl_secs: u64,
}

fn parse_tenant_labels(value: &str) -> Result<TenantLabels, String> {
    match value {
        "none" | "" => Ok(TenantLabels::None),
        "all" => Ok(TenantLabels::All),
        list => Ok(TenantLabels::Allow(
            list.split(',').map(str::to_owned).collect(),
        )),
    }
}

impl Args {
    fn pick_settings(&self) -> PickSettings {
        // `saturating_mul` so that an absurd value clamps instead of
        // wrapping to a tiny cap.
        const KB: u64 = 1024;
        PickSettings {
            tokenizer_mount_dir: self.tokenizer_mount_dir.clone(),
            tokenizer_warmup: self.tokenizer_warmup,
            render_pool_max_idle_per_host: self.render_pool_max_idle_per_host,
            body_max_request_bytes: self.body_max_request_kb.saturating_mul(KB),
            body_max_total_bytes: self.body_max_total_kb.saturating_mul(KB),
            tenant_labels: self.tenant_labels.clone(),
            observation_ttl: Duration::from_secs(self.observation_ttl_secs),
        }
    }
}

#[derive(Clone, Copy, ValueEnum)]
enum LogFormat {
    Text,
    Json,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // Nothing logs during parsing; --help/--version exit here.
    let args = Args::parse();

    let env_filter = || {
        tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"))
    };
    match args.log_format {
        LogFormat::Text => tracing_subscriber::fmt()
            .with_env_filter(env_filter())
            .init(),
        LogFormat::Json => tracing_subscriber::fmt()
            .json()
            .with_env_filter(env_filter())
            .init(),
    }

    let store = gateway_state::Store::new();

    // Metric families the proxy records into, registered under the
    // `gateway_` prefix; the admin server renders the registry.
    let metrics = gateway_runtime::Metrics::new();
    let mut registry = prometheus_client::registry::Registry::with_prefix("gateway");
    metrics.register(&mut registry);
    let registry = std::sync::Arc::new(registry);
    // The one registry of the fleet state and the router in this process.
    let kinference_registry = prometheus::Registry::new();

    // Readiness latch for the admin endpoint: flipped once the
    // config bootstrap has been applied, never flipped back.
    let (ready_tx, ready_rx) = watch::channel(false);

    // One drain channel is the whole shutdown story: the Watch side
    // is the shutdown signal every component
    // listens on, the Signal side is the barrier the driver waits
    // out. SIGTERM is what the kubelet sends on pod deletion —
    // handling it is what makes rolling updates drain instead of
    // riding out the grace period to SIGKILL.
    let grace = std::time::Duration::from_secs(args.drain_grace);
    let (drain_signal, drain_watch) = gateway_runtime::drain::channel();
    // The admin server drains on its own channel, chained after the
    // data drain: it must keep answering probes (as unready) while
    // connections finish, and stop only afterwards. shutting_down is
    // the level the probe state reads during that window.
    let (admin_signal, admin_watch) = gateway_runtime::drain::channel();
    let (shutting_down_tx, shutting_down_rx) = watch::channel(false);
    let driver = spawn_drain_driver(drain_signal, admin_signal, shutting_down_tx, grace)?;

    // Before the stream connects, so that a taken port ends the
    // process at startup.
    let listener = tokio::net::TcpListener::bind(args.listen_addr)
        .await
        .with_context(|| format!("binding --listen-addr {}", args.listen_addr))?;
    tracing::info!(addr = %args.listen_addr, "listening");

    let admin_handle = if let Some(addr) = args.admin_addr {
        let listener = tokio::net::TcpListener::bind(addr).await?;
        tracing::info!(%addr, "admin server listening");
        let probe_rx = spawn_probe_state(ready_rx.clone(), shutting_down_rx.clone());
        Some(tokio::spawn(admin::serve(
            listener,
            probe_rx,
            std::sync::Arc::clone(&registry),
            admin::KinferenceMetrics::new(store.fleet(), kinference_registry.clone()),
            admin_watch,
        )))
    } else {
        None
    };

    // The router starts before the stream connects.
    let picks = gateway_runtime::PickRuntime {
        registry: kinference_registry,
        hub_token: std::env::var("HUGGING_FACE_HUB_TOKEN")
            .ok()
            .filter(|token| !token.is_empty()),
        settings: args.pick_settings(),
    };
    let gateway = gateway_runtime::Gateway::new(store.clone(), metrics, picks)
        .context("starting the router")?;

    let client_id = args.client_id;
    let endpoint = gateway_cp_client::endpoint(args.control_plane)
        .map_err(|e| anyhow::anyhow!("invalid --control-plane URL: {e}"))?;
    let store_clone = store.clone();
    let w = drain_watch.clone();
    tracing::info!(?endpoint, client_id, "connecting to control plane");
    let cp_handle = tokio::spawn(async move {
        if let Err(err) =
            gateway_cp_client::run(endpoint, client_id, store_clone, ready_tx, async move {
                let _ = w.signaled().await;
            })
            .await
        {
            tracing::error!(
                error = &err as &dyn StdError,
                "control-plane client exited with error"
            );
        }
    });

    gateway.run(listener, drain_watch).await;

    // A signal ended the accept loop, and the driver waits out the
    // in-flight work under the grace deadline.
    let _ = driver.await;

    let _ = cp_handle.await;
    if let Some(handle) = admin_handle {
        let _ = handle.await;
    }

    Ok(())
}

/// Register SIGINT/SIGTERM and spawn the drain driver: on the first
/// signal, go unready and fire the data drain, waiting out in-flight
/// connections under the grace deadline, then drain the admin server
/// (which served unready probes throughout). A second signal skips
/// the wait and exits immediately — a courtesy for an impatient
/// operator; Kubernetes itself never sends a second SIGTERM.
fn spawn_drain_driver(
    data: gateway_runtime::drain::Signal,
    admin: gateway_runtime::drain::Signal,
    shutting_down: watch::Sender<bool>,
    grace: std::time::Duration,
) -> anyhow::Result<tokio::task::JoinHandle<()>> {
    use tokio::signal::unix::{SignalKind, signal as unix_signal};
    let mut interrupt = unix_signal(SignalKind::interrupt())?;
    let mut terminate = unix_signal(SignalKind::terminate())?;
    Ok(tokio::spawn(async move {
        tokio::select! {
            _ = interrupt.recv() => tracing::info!("SIGINT received; draining"),
            _ = terminate.recv() => tracing::info!("SIGTERM received; draining"),
        }
        let _ = shutting_down.send(true);
        tokio::spawn(async move {
            tokio::select! {
                _ = interrupt.recv() => {},
                _ = terminate.recv() => {},
            }
            tracing::warn!("second signal received; exiting immediately");
            std::process::exit(1);
        });
        if tokio::time::timeout(grace, data.drain()).await.is_err() {
            tracing::warn!("drain deadline expired with connections still open; exiting");
        }
        // Probe responses are sub-second; a short deadline is plenty.
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), admin.drain()).await;
    }))
}

/// Effective probe readiness = bootstrapped && not shutting down: a
/// draining pod goes unready so it leaves the Service endpoints while
/// in-flight work finishes.
fn spawn_probe_state(
    mut ready: watch::Receiver<bool>,
    mut shutdown: watch::Receiver<bool>,
) -> watch::Receiver<bool> {
    let (probe_tx, probe_rx) = watch::channel(false);
    tokio::spawn(async move {
        loop {
            let up = *ready.borrow_and_update() && !*shutdown.borrow_and_update();
            if probe_tx.send(up).is_err() {
                return;
            }
            tokio::select! {
                c = ready.changed() => { if c.is_err() { return; } }
                c = shutdown.changed() => { if c.is_err() { return; } }
            }
        }
    });
    probe_rx
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(extra: &[&str]) -> Args {
        let base = [
            "gatewayd",
            "--control-plane=http://cp:1",
            "--client-id=ns/gw",
        ];
        Args::try_parse_from(base.iter().chain(extra)).unwrap()
    }

    /// Without the flags, the settings hold the defaults.
    #[test]
    fn the_pick_settings_default() {
        let settings = args(&[]).pick_settings();
        assert_eq!(settings.body_max_request_bytes, 8 * 1024 * 1024);
        assert_eq!(settings.body_max_total_bytes, 256 * 1024 * 1024);
        assert_eq!(settings.tokenizer_mount_dir, None);
        assert!(settings.tokenizer_warmup);
        assert_eq!(settings.render_pool_max_idle_per_host, None);
        assert_eq!(settings.tenant_labels, TenantLabels::None);
        assert_eq!(settings.observation_ttl, Duration::from_secs(600));
    }

    /// Each flag reaches its setting, and a body limit turns into bytes.
    #[test]
    fn the_flags_set_the_pick_settings() {
        let settings = args(&[
            "--body-max-request-kb=64",
            "--body-max-total-kb=1024",
            "--tokenizer-mount-dir=/etc/tokenizers",
            "--tokenizer-warmup=false",
            "--render-pool-max-idle-per-host=0",
            "--tenant-labels=acme,globex",
            "--observation-ttl-secs=900",
        ])
        .pick_settings();
        assert_eq!(settings.body_max_request_bytes, 64 * 1024);
        assert_eq!(settings.body_max_total_bytes, 1024 * 1024);
        assert_eq!(
            settings.tokenizer_mount_dir,
            Some(PathBuf::from("/etc/tokenizers"))
        );
        assert!(!settings.tokenizer_warmup);
        assert_eq!(settings.render_pool_max_idle_per_host, Some(0));
        assert_eq!(
            settings.tenant_labels,
            TenantLabels::Allow(vec!["acme".into(), "globex".into()])
        );
        assert_eq!(settings.observation_ttl, Duration::from_secs(900));
    }

    /// `--tenant-labels` takes the two modes by name.
    #[test]
    fn tenant_labels_take_a_mode() {
        let labels = |flag: &str| args(&[flag]).pick_settings().tenant_labels;
        assert_eq!(labels("--tenant-labels=none"), TenantLabels::None);
        assert_eq!(labels("--tenant-labels=all"), TenantLabels::All);
    }

    /// A body limit that overflows in bytes clamps.
    #[test]
    fn a_body_limit_saturates() {
        let max = format!("--body-max-total-kb={}", u64::MAX);
        assert_eq!(args(&[&max]).pick_settings().body_max_total_bytes, u64::MAX);
    }
}

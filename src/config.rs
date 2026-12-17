use std::net::SocketAddr;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result};
use kinference_policy::PoolKey;
use serde::Deserialize;

use kinference_configstream::config::{DataPlaneConfig, GatewayConfig};
use kinference_configstream::translate::{PickSettings, TenantLabels as StreamTenantLabels};
use kinference_controller::ControllerConfig;
use kinference_controller::leader::{self, LeaderElectionConfig};
use kinference_controller::policy::PolicyConfig;
use kinference_controller::policy::worker_sets::KubernetesConfig;
use kinference_fleet::FleetConfig;
use kinference_fleet::coordinator::WorkerTaskSettings;
use kinference_fleet::discovery::DiscoveryConfig;
use kinference_fleet::ingest::{DEFAULT_REPLAY_TIMEOUT, IngestConfig};
use kinference_fleet::pool::{ReapPolicy, WorkerSetSpec};
use kinference_fleet_state::pool::PoolSpec;
use kinference_fleet_state::profile::ProfileConfig;

/// `tokenize`: the tokenization settings that gatewayd's pick uses for
/// every pool. The mode is set per profile.
#[derive(Debug, Clone, Deserialize, Default)]
pub struct TokenizeSettings {
    /// Idle keep-alive connections that gatewayd keeps per render host.
    /// `None` means 16.
    #[serde(default)]
    pub pool_max_idle_per_host: Option<usize>,
    #[serde(default)]
    pub local: LocalTokenizeSettings,
}

/// `tokenize.local`: the settings of gatewayd's local tokenizer.
#[derive(Debug, Clone, Deserialize)]
pub struct LocalTokenizeSettings {
    /// Directory in gatewayd's pod that holds
    /// `{mount_dir}/{model_name}/{tokenizer,tokenizer_config}.json`.
    #[serde(default)]
    pub mount_dir: Option<PathBuf>,
    /// Load tokenizers for newly discovered models in the background instead
    /// of on first request.
    #[serde(default = "default_warmup")]
    pub warmup: bool,
}

impl Default for LocalTokenizeSettings {
    fn default() -> Self {
        Self {
            mount_dir: None,
            warmup: default_warmup(),
        }
    }
}

fn default_warmup() -> bool {
    true
}

/// `metrics`: labelling of the pick's metrics.
#[derive(Debug, Clone, Deserialize, Default)]
pub struct MetricsSettings {
    /// Which tenants get their own `tenant` label value. Off by default because
    /// tenants are caller-supplied and therefore unbounded.
    #[serde(default)]
    pub tenant_labels: TenantLabels,
}

/// Which tenants get their own `tenant` label value:
///
/// ```json
/// "tenant_labels": "none"              // default; everything buckets under "default"
/// "tenant_labels": "all"               // every tenant gets its own label
/// "tenant_labels": ["acme", "globex"]  // these keep their identity; the rest bucket
/// ```
///
/// `[]` is equivalent to `"none"`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum TenantLabels {
    #[default]
    None,
    /// Unbounded cardinality: about 91 series per (model, qos, tenant).
    All,
    Allow(Vec<String>),
}

// Hand-written instead of `#[serde(untagged)]` so a typo like `"sure"` gets an
// error naming what was expected, rather than untagged's generic message.
impl<'de> serde::Deserialize<'de> for TenantLabels {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = TenantLabels;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str(r#""none", "all", or a list of tenant ids"#)
            }

            fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
                match v {
                    "none" => Ok(TenantLabels::None),
                    "all" => Ok(TenantLabels::All),
                    other => Err(E::invalid_value(serde::de::Unexpected::Str(other), &self)),
                }
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Self::Value, A::Error> {
                let mut out = Vec::new();
                while let Some(s) = seq.next_element::<String>()? {
                    out.push(s);
                }
                Ok(if out.is_empty() {
                    TenantLabels::None
                } else {
                    TenantLabels::Allow(out)
                })
            }
        }
        d.deserialize_any(V)
    }
}

#[derive(Debug, Clone, Deserialize)]
// Unknown top-level keys are a startup error, so a mistyped or renamed key
// can't silently fall back to its default. Not applied to the nested sections
// or to `WorkerConfig`.
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Named bundles of routing tuning that worker sets reference by name.
    ///
    /// Part of a profile is calibrated against hardware and workload, so name
    /// profiles accordingly (`qwen32b-h100-tp2`, not `qwen32b`).
    #[serde(default, rename = "profile")]
    pub profiles: Vec<ProfileConfig>,
    /// The worker sets this instance manages. Workers within a set share model
    /// and engine. Requests are routed by `model` through
    /// the model index; when several sets serve one model, all are
    /// scored (see `service::best_group`). At least one is required unless
    /// `kubernetes.enabled` is set.
    #[serde(default, rename = "workerset")]
    pub worker_sets: Vec<WorkerSetConfig>,
    /// Milliseconds between `/metrics` scrapes per worker. Defaults to 1000;
    /// clamped to at least 1.
    #[serde(default)]
    pub metrics_poll_ms: Option<u64>,
    /// Wall-clock budget (ms) for a single `replay_gap` call against the DEALER
    /// socket; events left unreplayed are picked up by later gap detection.
    /// Defaults to 60000. The initial drain can take 40-60s on a long event
    /// history (150-250 events/sec observed).
    #[serde(default)]
    pub replay_timeout_ms: Option<u64>,
    /// Seconds between `/v1/models` refreshes per worker. The list only changes
    /// when LoRA adapters are loaded or unloaded. Defaults to 30.
    #[serde(default)]
    pub models_refresh_secs: Option<u64>,
    /// TTL, in seconds, for a pick's in-flight bookkeeping when the caller
    /// never reports. Must exceed the worst-case *full* response time, since a
    /// non-streaming caller only reports at completion; otherwise its state is
    /// swept mid-flight. Defaults to 600.
    #[serde(default)]
    pub observation_ttl_secs: Option<u64>,
    /// Ceiling on the request bodies that one gatewayd buffers for the pick
    /// at one time. Keep it well under gatewayd's memory limit. Defaults to
    /// 262144 KB (256 MiB). 1 KB = 1024 bytes.
    #[serde(default)]
    pub body_max_total_kb: Option<u64>,
    /// Ceiling on one request body that gatewayd buffers for the pick. A
    /// 150k-token prompt is roughly 1 MiB of JSON. Defaults to 8192 KB
    /// (8 MiB).
    #[serde(default)]
    pub body_max_request_kb: Option<u64>,
    /// HTTP bind address for the admin listener: `/readyz`, `/metrics` and `/api`.
    /// Unset disables them.
    #[serde(default)]
    pub admin_listen: Option<SocketAddr>,
    #[serde(default)]
    pub tokenize: TokenizeSettings,
    #[serde(default)]
    pub policy: PolicyConfig,
    /// Labelling of the pick's metrics, which gatewayd publishes. Not to be
    /// confused with `metrics_poll_ms` and friends, which concern scraping
    /// the engines.
    #[serde(default)]
    pub metrics: MetricsSettings,
    /// Derive worker sets from `InferenceWorkerSet` CRs. Independent of
    /// `policy.enabled`, so CRD discovery doesn't require CRD routing rules.
    #[serde(default)]
    pub kubernetes: KubernetesConfig,
    #[serde(default)]
    pub leader_election: LeaderElectionConfig,
    #[serde(default)]
    pub gateway: GatewayConfig,
    #[serde(default)]
    pub data_plane: DataPlaneConfig,
    /// The ingest switches from the environment, plus the resolved
    /// `replay_timeout_ms`. Filled by [`Self::read_env`]; not a file key.
    #[serde(skip)]
    pub ingest: IngestConfig,
}

/// A `workerset` entry: one config-declared worker set. The Kubernetes equivalent is an
/// `InferenceWorkerSet`; both reduce to a [`WorkerSetSpec`].
#[derive(Debug, Clone, Deserialize)]
pub struct WorkerSetConfig {
    /// Must be unique.
    pub name: String,
    /// The profile supplying this set's tuning. Required.
    pub profile: String,
    /// Base URL of a render service. The render backend appends the render
    /// path of the API call. When unset, renders rotate across the set's own
    /// workers.
    #[serde(default)]
    pub render_base_url: Option<String>,
    #[serde(default)]
    pub discovery: DiscoveryConfig,
}

impl Config {
    /// Load the JSON config file at `path`, as the Helm chart renders it with
    /// `toJson`.
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("reading config from {}", path.display()))?;
        let mut cfg: Self = serde_json::from_str(&text)
            .with_context(|| format!("parsing config from {}", path.display()))?;
        cfg.validate()?;
        cfg.read_env();
        Ok(cfg)
    }

    /// Read the environment into the fields the file cannot set. This runs
    /// once, here, so no subsystem reads `std::env` after startup.
    fn read_env(&mut self) {
        self.ingest = IngestConfig {
            disabled: std::env::var("KINFERENCE_DISABLE_INGEST").is_ok(),
            replay: std::env::var("KINFERENCE_ENABLE_REPLAY").is_ok(),
            replay_timeout: self
                .replay_timeout_ms
                .map(Duration::from_millis)
                .unwrap_or(DEFAULT_REPLAY_TIMEOUT),
        };
        self.leader_election.identity = leader::identity(std::env::var("POD_NAME").ok());
    }

    /// Reject leader-election timings that can't work. In particular,
    /// `renew_grace >= lease_duration` would make the elector renew in a tight
    /// loop against the apiserver.
    fn validate_leader_election(&self) -> Result<()> {
        let le = &self.leader_election;
        if !le.enabled {
            return Ok(());
        }
        if le.lease_name.trim().is_empty() {
            anyhow::bail!("leader_election.lease_name must be non-empty");
        }
        for (field, v) in [
            ("lease_duration_secs", le.lease_duration_secs),
            ("renew_grace_secs", le.renew_grace_secs),
            ("retry_secs", le.retry_secs),
        ] {
            if v == 0 {
                anyhow::bail!("leader_election.{field} must be > 0");
            }
        }
        if le.renew_grace_secs >= le.lease_duration_secs {
            anyhow::bail!(
                "leader_election.renew_grace_secs ({}) must be < lease_duration_secs ({}). \
                 The holder renews once it is within `renew_grace_secs` of expiry, so a grace \
                 window covering the whole duration means it is always due for renewal: the \
                 elector never sleeps and rewrites the Lease in a tight loop against the \
                 apiserver.",
                le.renew_grace_secs,
                le.lease_duration_secs
            );
        }
        Ok(())
    }

    /// The config stream fills its snapshots from the policy snapshot and
    /// from CR-declared worker sets, so an enabled section needs both.
    fn validate_gateway(&self) -> Result<()> {
        let gw = &self.gateway;
        if !gw.enabled {
            return Ok(());
        }
        if !self.policy.enabled {
            anyhow::bail!("gateway.enabled = true requires policy.enabled = true");
        }
        if !self.kubernetes.enabled {
            anyhow::bail!("gateway.enabled = true requires kubernetes.enabled = true");
        }
        gw.validate().context("gateway")
    }

    /// Resolve every `workerset` entry against its profile. An unknown
    /// profile is an error listing the defined ones.
    pub fn worker_set_specs(&self) -> Result<Vec<WorkerSetSpec>> {
        let by_name: std::collections::HashMap<&str, &ProfileConfig> =
            self.profiles.iter().map(|p| (p.name.as_str(), p)).collect();
        self.worker_sets
            .iter()
            .map(|ws| {
                let profile = by_name.get(ws.profile.as_str()).ok_or_else(|| {
                    let mut defined: Vec<&str> =
                        self.profiles.iter().map(|p| p.name.as_str()).collect();
                    defined.sort_unstable();
                    anyhow::anyhow!(
                        "workerset `{}` names profile `{}`, which is not defined. \
                         Defined profiles: [{}]",
                        ws.name,
                        ws.profile,
                        defined.join(", ")
                    )
                })?;
                Ok(WorkerSetSpec {
                    pool: PoolSpec {
                        key: PoolKey::local(&ws.name),
                        name: ws.name.clone(),
                        profile: profile.name.clone(),
                        predictor: profile.predictor.clone(),
                        picker: profile.picker.clone(),
                        tokenize_mode: profile.tokenize.mode,
                        render_base_url: ws.render_base_url.clone(),
                        // Only CRs can set these.
                        models_refresh_secs: None,
                        static_models: None,
                    },
                    discovery: ws.discovery.clone(),
                })
            })
            .collect()
    }

    /// TTL of a pick's in-flight bookkeeping: the pending observation, the
    /// inflight counter and the inflight-prefix entry. Must exceed the
    /// worst-case full response time; see `observation_ttl_secs`.
    fn observation_ttl(&self) -> Duration {
        Duration::from_secs(self.observation_ttl_secs.unwrap_or(600))
    }

    /// The settings of a pick that the config stream sends to each gatewayd.
    pub fn pick_settings(&self) -> PickSettings {
        // Config is in KB; gatewayd counts bytes. `saturating_mul` so an
        // absurd value clamps instead of wrapping to a tiny cap.
        const KB: u64 = 1024;
        PickSettings {
            tokenizer_mount_dir: self
                .tokenize
                .local
                .mount_dir
                .as_ref()
                .map(|dir| dir.to_string_lossy().into_owned()),
            tokenizer_warmup: self.tokenize.local.warmup,
            render_pool_max_idle_per_host: self
                .tokenize
                .pool_max_idle_per_host
                .map(|n| u32::try_from(n).unwrap_or(u32::MAX)),
            body_max_request_bytes: self
                .body_max_request_kb
                .unwrap_or(8 * 1024)
                .saturating_mul(KB),
            body_max_total_bytes: self
                .body_max_total_kb
                .unwrap_or(256 * 1024)
                .saturating_mul(KB),
            tenant_labels: match &self.metrics.tenant_labels {
                TenantLabels::None => StreamTenantLabels::None,
                TenantLabels::All => StreamTenantLabels::All,
                TenantLabels::Allow(tenants) => StreamTenantLabels::Allow(tenants.clone()),
            },
            observation_ttl_secs: self.observation_ttl().as_secs(),
        }
    }

    /// The fleet's settings, with every `workerset` entry resolved.
    pub fn fleet(&self) -> Result<FleetConfig> {
        let observation_ttl = self.observation_ttl();
        Ok(FleetConfig {
            specs: self.worker_set_specs()?,
            workers: WorkerTaskSettings {
                poll_ms: self.metrics_poll_ms.unwrap_or(1000),
                models_refresh_secs: self.models_refresh_secs.unwrap_or(30),
                ingest: self.ingest,
                observation_ttl,
            },
            reap: ReapPolicy {
                linger: Duration::from_secs(30),
                // A retired pool must outlive observations that may still
                // reference it.
                backstop: observation_ttl.max(Duration::from_secs(600)),
            },
        })
    }

    /// The control plane's settings.
    pub fn controller(&self) -> ControllerConfig {
        ControllerConfig {
            kubernetes: self.kubernetes.clone(),
            policy: self.policy.clone(),
            leader_election: self.leader_election.clone(),
            profiles: self.profiles.clone(),
            secret_namespaces: self.gateway.secret_namespaces.clone(),
        }
    }

    /// Validate cross-set invariants.
    fn validate(&self) -> Result<()> {
        if self.worker_sets.is_empty() && !self.kubernetes.enabled {
            anyhow::bail!(
                "at least one workerset is required (or set kubernetes.enabled = true \
                 to derive them from InferenceWorkerSet CRs)"
            );
        }
        if self.kubernetes.enabled && self.profiles.is_empty() {
            // Every InferenceWorkerSet names a profile, so none could be
            // materialized.
            anyhow::bail!(
                "kubernetes.enabled = true but no profile is defined; every \
                 InferenceWorkerSet names a profile, so none could be materialized"
            );
        }
        self.validate_leader_election()?;
        self.validate_gateway()?;
        let mut seen_profiles = std::collections::HashSet::new();
        for p in &self.profiles {
            if p.name.trim().is_empty() {
                anyhow::bail!("every profile must have a non-empty `name`");
            }
            if !seen_profiles.insert(p.name.clone()) {
                anyhow::bail!("duplicate profile name: {}", p.name);
            }
        }
        let specs = self.worker_set_specs()?;
        let mut seen_set_names = std::collections::HashSet::new();
        for spec in &specs {
            if spec.pool.name.trim().is_empty() {
                anyhow::bail!("every workerset must have a non-empty `name`");
            }
            if !seen_set_names.insert(spec.pool.name.clone()) {
                anyhow::bail!("duplicate workerset name: {}", spec.pool.name);
            }
            if spec
                .discovery
                .service_name
                .as_deref()
                .unwrap_or("")
                .is_empty()
            {
                anyhow::bail!(
                    "workerset {}: discovery.service_name is required",
                    spec.pool.name
                );
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

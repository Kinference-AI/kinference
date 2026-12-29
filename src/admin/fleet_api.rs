//! `GET /api/fleet`: this replica's live view of the fleet, as JSON.
//!
//! A client may poll every replica and merge the answers: it keys a worker
//! by `workerset` and `endpoint` and keeps the row with the newest
//! `observed_at`. `instance.boot_id` changes when the process restarts, so
//! a client can tell a restart from a stall.
//!
//! Read-only, like the policy API: the handler reads snapshots and changes
//! no state. Field names are snake_case and stable; an unknown value is
//! `null`, never a missing key.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Instant;

use axum::{
    Json,
    extract::{FromRef, State},
    response::{IntoResponse, Response},
};
use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use kinference_fleet_state::gauges::is_responsive;
use kinference_fleet_state::pool::PoolRegistry;
use kinference_fleet_state::samples::{MetricsRegistry, ModelEntry};
use kinference_policy::PoolId;
use kinference_policy::resolved::ResolvedWorkerSet;
use kinference_policy::store::PolicyStore;
use serde::Serialize;

/// Which process answered.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Instance {
    /// The pod name: `POD_NAME`, else the hostname, else a random name, as
    /// for the leader Lease.
    pub pod: String,
    /// 32 hex digits, drawn once per process.
    pub boot_id: String,
}

impl Instance {
    /// An instance with a fresh random `boot_id`.
    pub fn new(pod: String) -> Self {
        let mut b = [0u8; 16];
        // On failure the id is all zeros, which still names this process
        // well enough for a client.
        let _ = getrandom::fill(&mut b);
        Self {
            pod,
            boot_id: b.iter().map(|x| format!("{x:02x}")).collect(),
        }
    }
}

/// The `/api/fleet` body.
#[derive(Debug, PartialEq, Serialize)]
pub(super) struct FleetView {
    pub(super) instance: Instance,
    /// RFC 3339, UTC: when this replica built the view.
    pub(super) observed_at: String,
    /// Sorted by `name`.
    pub(super) models: Vec<ModelView>,
    /// Sorted by `workerset`, then `endpoint`.
    pub(super) workers: Vec<WorkerView>,
}

/// One model name that some worker reports in `/v1/models`, or that a worker
/// set declares as its static model list.
#[derive(Debug, PartialEq, Serialize)]
pub(super) struct ModelView {
    pub(super) name: String,
    /// Client-facing aliases that the worker sets serving `name` declare in
    /// `spec.models`, sorted. Empty when policy is off.
    pub(super) aliases: Vec<String>,
    /// `max_model_len` across the workers serving `name`, or `null` when no
    /// worker reported one.
    pub(super) context_window: Option<ContextWindow>,
    pub(super) endpoints_ready: u32,
    /// Workers that serve `name` but have not finished their first
    /// `/v1/models` scrape or KV-event sync.
    pub(super) endpoints_not_ready: u32,
    /// Names of the worker sets serving `name`, sorted.
    pub(super) served_by: Vec<String>,
}

/// In tokens.
#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
pub(super) struct ContextWindow {
    pub(super) min: u32,
    pub(super) max: u32,
}

/// The worker state that `kinference_workers` counts.
#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum WorkerState {
    Ok,
    Unresponsive,
}

/// One worker, as this replica sees it.
#[derive(Debug, PartialEq, Serialize)]
pub(super) struct WorkerView {
    /// `ip:port`, the address that a pick returns and the `worker` label of
    /// the per-worker gauges.
    pub(super) endpoint: String,
    pub(super) worker_id: String,
    pub(super) pod: Option<String>,
    pub(super) workerset: String,
    /// The models that the router routes to this worker, sorted.
    pub(super) models: Vec<String>,
    /// Pickable: `/v1/models` scraped and the KV-event sync done.
    pub(super) ready: bool,
    pub(super) state: WorkerState,
    /// 30s mean, 0..1. `null` before the first scrape.
    pub(super) kv_cache_usage: Option<f64>,
    /// 30s mean. `null` before the first scrape.
    pub(super) queued_prompts: Option<f64>,
    /// RFC 3339, UTC: the last successful `/metrics` scrape, or `null`.
    pub(super) observed_at: Option<String>,
}

/// What `/api/fleet` reads. Snapshot readers only.
#[derive(Clone)]
pub(super) struct FleetApiState {
    pub(super) instance: Instance,
    pub(super) pools: Arc<PoolRegistry>,
    pub(super) metrics: Arc<MetricsRegistry>,
    pub(super) policy: Option<Arc<PolicyStore>>,
}

impl FromRef<super::AppState> for FleetApiState {
    fn from_ref(state: &super::AppState) -> Self {
        state.fleet_api.clone()
    }
}

/// `GET /api/fleet`.
pub(super) async fn fleet(State(st): State<FleetApiState>) -> Response {
    Json(fleet_view(&st, Instant::now(), Utc::now())).into_response()
}

fn rfc3339(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// The wall-clock time of `at`, given one reading of both clocks.
fn wall_time(at: Instant, now: Instant, now_wall: DateTime<Utc>) -> DateTime<Utc> {
    let age = TimeDelta::from_std(now.saturating_duration_since(at)).unwrap_or(TimeDelta::MAX);
    now_wall.checked_sub_signed(age).unwrap_or(now_wall)
}

#[derive(Default)]
struct ModelAcc {
    aliases: BTreeSet<String>,
    context_window: Option<ContextWindow>,
    ready: u32,
    not_ready: u32,
    served_by: BTreeSet<String>,
}

/// The view at `now`. The models come from each pool's `by_model` index, so
/// they agree with what routing sees and with `kinference_workers_by_model`.
/// Readiness is `WorkerEntry::is_ready`, not that gauge's scrape age.
pub(super) fn fleet_view(st: &FleetApiState, now: Instant, now_wall: DateTime<Utc>) -> FleetView {
    let policy = st.policy.as_ref().map(|s| s.snapshot());
    let declared: HashMap<PoolId, &ResolvedWorkerSet> = policy
        .iter()
        .flat_map(|p| p.worker_sets())
        .filter_map(|e| e.bound.as_ref().ok())
        .map(|ws| (ws.pool_id, ws))
        .collect();

    let mut models: BTreeMap<String, ModelAcc> = BTreeMap::new();
    let mut workers = Vec::new();
    for pool in st.pools.snapshot().iter() {
        let mut models_of: HashMap<u64, Vec<String>> = HashMap::new();
        // Each worker's `/v1/models` answer, read once per request.
        let mut windows: HashMap<u64, Vec<ModelEntry>> = HashMap::new();
        for model in pool.registry.known_models() {
            let serving = pool.registry.workers_for_model(&model);
            if serving.is_empty() {
                continue;
            }
            let acc = models.entry(model.clone()).or_default();
            acc.served_by.insert(pool.name.clone());
            if let Some(ws) = declared.get(&pool.id) {
                acc.aliases.extend(ws.aliases_for(&model));
            }
            for (id, entry) in serving {
                if entry.is_ready() {
                    acc.ready += 1;
                } else {
                    acc.not_ready += 1;
                }
                let len = windows
                    .entry(id)
                    .or_insert_with(|| st.metrics.models(id).models)
                    .iter()
                    .find(|m| m.name == model)
                    .and_then(|m| m.max_model_len);
                if let Some(len) = len {
                    acc.context_window = Some(match acc.context_window {
                        None => ContextWindow { min: len, max: len },
                        Some(w) => ContextWindow {
                            min: w.min.min(len),
                            max: w.max.max(len),
                        },
                    });
                }
                models_of.entry(id).or_default().push(model.clone());
            }
        }
        for (id, entry) in pool.registry.iter_snapshot() {
            let sample = st.metrics.sample(id);
            let mut served = models_of.remove(&id).unwrap_or_default();
            served.sort_unstable();
            workers.push(WorkerView {
                ready: entry.is_ready(),
                endpoint: entry.score_addr,
                worker_id: entry.worker_id_str,
                pod: entry.pod_name,
                workerset: pool.name.clone(),
                models: served,
                state: if is_responsive(&st.metrics, id) {
                    WorkerState::Ok
                } else {
                    WorkerState::Unresponsive
                },
                kv_cache_usage: sample.map(|s| f64::from(s.kv_cache_usage_mean)),
                queued_prompts: sample.map(|s| f64::from(s.waiting_mean)),
                observed_at: sample
                    .and_then(|s| s.scraped_at)
                    .map(|at| rfc3339(wall_time(at, now, now_wall))),
            });
        }
    }
    workers.sort_by(|a, b| (&a.workerset, &a.endpoint).cmp(&(&b.workerset, &b.endpoint)));

    FleetView {
        instance: st.instance.clone(),
        observed_at: rfc3339(now_wall),
        models: models
            .into_iter()
            .map(|(name, acc)| ModelView {
                name,
                aliases: acc.aliases.into_iter().collect(),
                context_window: acc.context_window,
                endpoints_ready: acc.ready,
                endpoints_not_ready: acc.not_ready,
                served_by: acc.served_by.into_iter().collect(),
            })
            .collect(),
        workers,
    }
}

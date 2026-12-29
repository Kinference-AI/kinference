//! The model names that a client can send, read from the fleet state.

use std::collections::{BTreeMap, HashMap};

use kinference_policy::{PoolId, resolved::ResolvedWorkerSet};

use crate::fleet::FleetView;

/// One name a client can send as `model`: a model name that a ready
/// worker serves, or an alias that a worker set declares for one.
#[derive(Debug, PartialEq, Eq)]
pub struct ClientModel {
    pub name: String,
    /// The smallest `max_model_len`, in tokens, across the workers that
    /// serve the name, or `None` when no worker reported one.
    pub context_window: Option<u32>,
}

impl FleetView {
    /// The names a client can send, sorted. A model makes the list when a
    /// ready worker serves it, and an alias when its model does. A name
    /// two models share, such as an alias that two worker sets declare,
    /// appears once, with the smaller context window.
    pub fn client_models(&self) -> Vec<ClientModel> {
        // `from_pools` carries no worker set entries, so the aliases come
        // from the pools' local destinations.
        let policy = self.policy.snapshot();
        let mut declared: HashMap<PoolId, &ResolvedWorkerSet> = HashMap::new();
        for pool in policy.pools() {
            for set in pool.local_destinations() {
                declared.insert(set.pool_id, set);
            }
        }

        let mut windows: BTreeMap<String, Option<u32>> = BTreeMap::new();
        let pools = self.handles.pools.snapshot();
        for pool in pools.iter() {
            let mut scraped: HashMap<u64, _> = HashMap::new();
            for model in pool.registry.known_models() {
                let serving = pool.registry.workers_for_model(&model);
                if !serving.iter().any(|(_, entry)| entry.is_ready()) {
                    continue;
                }
                let window = serving
                    .iter()
                    .filter_map(|(id, _)| {
                        scraped
                            .entry(*id)
                            .or_insert_with(|| self.handles.scrape.models(*id))
                            .models
                            .iter()
                            .find(|m| m.name == model)
                            .and_then(|m| m.max_model_len)
                    })
                    .min();
                let aliases = declared
                    .get(&pool.id)
                    .map(|ws| ws.aliases_for(&model))
                    .unwrap_or_default();
                for id in std::iter::once(model).chain(aliases) {
                    windows
                        .entry(id)
                        .and_modify(|w| *w = smaller(*w, window))
                        .or_insert(window);
                }
            }
        }
        windows
            .into_iter()
            .map(|(name, context_window)| ClientModel {
                name,
                context_window,
            })
            .collect()
    }
}

/// The smaller of two windows; `None` means no worker reported one.
fn smaller(a: Option<u32>, b: Option<u32>) -> Option<u32> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use crate::fleet::{Destination, InferencePool, Worker, WorkerSet};
    use crate::key::InferencePoolKey;
    use crate::store::Store;
    use kinference_fleet_state::pool::test_spec;
    use kinference_fleet_state::samples::ModelEntry;
    use kinference_fleet_state::workers::WorkerEntry;
    use kinference_policy::PoolKey;
    use kinference_policy::compile::CompiledPolicy;
    use kinference_policy::spec::ModelAlias;

    fn key(name: &str) -> PoolKey {
        PoolKey::namespaced("infra", name)
    }

    fn worker_set(name: &str, aliases: &[(&str, &[&str])]) -> WorkerSet {
        let mut spec = test_spec(name);
        spec.key = key(name);
        WorkerSet {
            spec,
            labels: BTreeMap::new(),
            aliases: aliases
                .iter()
                .map(|&(name, aliases)| ModelAlias {
                    name: Some(name.into()),
                    aliases: aliases.iter().map(|&a| a.into()).collect(),
                })
                .collect(),
            service_name: format!("{name}-svc"),
            kv_events_declared: true,
        }
    }

    fn worker(id: u64, set: &str, model: &str, len: Option<u32>, ready: bool) -> Worker {
        Worker {
            id,
            worker_set: key(set),
            entry: WorkerEntry {
                worker_id_str: format!("infra/w-{id}"),
                model_name_hint: None,
                current_models: vec![model.to_string()],
                http_url: None,
                indexed_group: None,
                initial_sync_complete: ready,
                kv_events_observed: false,
                score_addr: format!("10.0.0.{id}:8000"),
                engine: None,
                pod_name: None,
                namespace: None,
                node_name: None,
                node_ip: None,
                pod_ip: None,
                availability_zone: None,
                instance_type: None,
            },
            models: vec![ModelEntry {
                name: model.to_string(),
                max_model_len: len,
            }],
        }
    }

    fn inference_pool(name: &str, sets: &[&str]) -> InferencePool {
        InferencePool {
            key: InferencePoolKey::new("infra", name),
            resource_version: "7".into(),
            policy: Arc::new(CompiledPolicy::serve_as_asked("<implicit>")),
            policy_source: None,
            destinations: sets
                .iter()
                .map(|s| Destination::WorkerSet(key(s)))
                .collect(),
        }
    }

    fn names(store: &Store) -> Vec<(String, Option<u32>)> {
        store
            .fleet()
            .client_models()
            .into_iter()
            .map(|m| (m.name, m.context_window))
            .collect()
    }

    /// A ready worker's model makes the list under its own name and under
    /// every alias its worker set declares.
    #[tokio::test]
    async fn the_list_names_each_ready_model_and_its_aliases() {
        let store = Store::new();
        store.upsert_worker_set(worker_set(
            "h100",
            &[("google/gemma-4-12B-it", &["gemma-4", "small"])],
        ));
        store.upsert_worker(worker(1, "h100", "google/gemma-4-12B-it", Some(8192), true));
        store.upsert_inference_pool(inference_pool("smoke", &["h100"]));

        assert_eq!(
            names(&store),
            [
                ("gemma-4".into(), Some(8192)),
                ("google/gemma-4-12B-it".into(), Some(8192)),
                ("small".into(), Some(8192)),
            ]
        );
    }

    /// A model whose every worker is still syncing stays out, and so do
    /// its aliases.
    #[tokio::test]
    async fn a_model_with_no_ready_worker_stays_out() {
        let store = Store::new();
        store.upsert_worker_set(worker_set("h100", &[("qwen/qwen-coder", &["coder"])]));
        store.upsert_worker(worker(1, "h100", "qwen/qwen-coder", Some(32768), false));
        store.upsert_inference_pool(inference_pool("smoke", &["h100"]));

        assert_eq!(names(&store), Vec::<(String, Option<u32>)>::new());
    }

    /// An alias two worker sets declare appears once, with the smaller of
    /// the two windows. A worker that reported no window leaves the
    /// window of a model that has one.
    #[tokio::test]
    async fn a_shared_name_keeps_the_smaller_window() {
        let store = Store::new();
        store.upsert_worker_set(worker_set("h100", &[("zai-org/GLM-5.3", &["small"])]));
        store.upsert_worker_set(worker_set("a10", &[("google/gemma-4-12B-it", &["small"])]));
        store.upsert_worker(worker(1, "h100", "zai-org/GLM-5.3", Some(4096), true));
        store.upsert_worker(worker(2, "h100", "zai-org/GLM-5.3", None, true));
        store.upsert_worker(worker(3, "a10", "google/gemma-4-12B-it", Some(8192), true));
        store.upsert_inference_pool(inference_pool("smoke", &["h100", "a10"]));

        assert_eq!(
            names(&store),
            [
                ("google/gemma-4-12B-it".into(), Some(8192)),
                ("small".into(), Some(4096)),
                ("zai-org/GLM-5.3".into(), Some(4096)),
            ]
        );
    }

    /// A window counts even while its worker is still syncing, so the
    /// list never lets a client outgrow a smaller worker to come.
    #[tokio::test]
    async fn a_not_ready_worker_counts_for_its_window() {
        let store = Store::new();
        store.upsert_worker_set(worker_set("h100", &[]));
        store.upsert_worker(worker(1, "h100", "gemma", Some(8192), true));
        store.upsert_worker(worker(2, "h100", "gemma", Some(4096), false));
        store.upsert_inference_pool(inference_pool("smoke", &["h100"]));

        assert_eq!(names(&store), [("gemma".into(), Some(4096))]);
    }

    #[tokio::test]
    async fn an_empty_fleet_gives_an_empty_list() {
        assert_eq!(Store::new().fleet().client_models(), Vec::new());
    }
}

//! Policy snapshots and Secrets for tests.

use std::sync::Arc;

use k8s_openapi::ByteString;
use k8s_openapi::api::core::v1::Secret;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kinference_policy::crd::{InferencePool, InferenceWorkerSet};
use kinference_policy::resolve::{PolicyIndex, PoolIndex, RejectionIndex, resolve};
use kinference_policy::{PoolId, PoolKey};

/// A Secret with `data`.
pub(crate) fn secret(ns: &str, name: &str, data: &[(&str, &[u8])]) -> Arc<Secret> {
    Arc::new(Secret {
        metadata: ObjectMeta {
            namespace: Some(ns.to_string()),
            name: Some(name.to_string()),
            ..Default::default()
        },
        data: Some(
            data.iter()
                .map(|(k, v)| ((*k).to_string(), ByteString(v.to_vec())))
                .collect(),
        ),
        ..Default::default()
    })
}

/// An `InferencePool` that lists the named worker sets of its namespace.
pub(crate) fn pool(ns: &str, name: &str, worker_sets: &[&str]) -> Arc<InferencePool> {
    let destinations: Vec<serde_json::Value> = worker_sets
        .iter()
        .map(|ws| serde_json::json!({"kind": "InferenceWorkerSet", "name": ws}))
        .collect();
    Arc::new(
        serde_json::from_value(serde_json::json!({
            "apiVersion": "kinference.buoyant.io/v1alpha1",
            "kind": "InferencePool",
            "metadata": {"name": name, "namespace": ns},
            "spec": {"destinations": destinations},
        }))
        .expect("a valid InferencePool"),
    )
}

/// An `InferenceWorkerSet` and the id of the pool that it became, or `None`
/// for a worker set without a pool.
pub(crate) fn worker_set(
    ns: &str,
    name: &str,
    id: impl Into<Option<PoolId>>,
) -> (Arc<InferenceWorkerSet>, Option<PoolId>) {
    let set = serde_json::from_value(serde_json::json!({
        "apiVersion": "kinference.buoyant.io/v1alpha1",
        "kind": "InferenceWorkerSet",
        "metadata": {"name": name, "namespace": ns},
        "spec": {"serviceRef": {"name": name}, "profile": "default"},
    }))
    .expect("a valid InferenceWorkerSet");
    (Arc::new(set), id.into())
}

/// The listed snapshot of `pools` over `worker_sets`.
pub(crate) fn index(
    pools: &[Arc<InferencePool>],
    worker_sets: &[(Arc<InferenceWorkerSet>, Option<PoolId>)],
) -> PolicyIndex {
    let sets: Vec<Arc<InferenceWorkerSet>> = worker_sets.iter().map(|(s, _)| s.clone()).collect();
    let by_key: PoolIndex = worker_sets
        .iter()
        .filter_map(|(s, id)| {
            let meta = &s.metadata;
            let key = PoolKey::namespaced(
                meta.namespace.clone().unwrap_or_default(),
                meta.name.clone().unwrap_or_default(),
            );
            Some((key, (*id)?))
        })
        .collect();
    resolve(
        pools,
        &[],
        &sets,
        &[],
        &[],
        &[],
        &by_key,
        &RejectionIndex::new(),
    )
}

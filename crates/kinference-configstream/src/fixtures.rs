//! Policy snapshots and Secrets for tests.

use std::sync::Arc;

use k8s_openapi::ByteString;
use k8s_openapi::api::core::v1::Secret;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use kinference_policy::resolved::PolicyIndex;
use kinference_policy::{PoolId, PoolKey};
use kinference_resources::crd::{InferencePool, InferenceProvider, InferenceWorkerSet};
use kinference_resources::resolve::{PoolIndex, RejectionIndex, resolve};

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

/// An `InferenceProvider` whose spec is `backend`, an object with
/// `baseURL` and optionally `tls` and `auth`, plus an API and a model.
pub(crate) fn provider(ns: &str, name: &str, backend: serde_json::Value) -> Arc<InferenceProvider> {
    let mut spec = backend;
    spec["api"] = "OpenAI".into();
    spec["models"] = serde_json::json!([{"name": "gpt-4o"}]);
    Arc::new(
        serde_json::from_value(serde_json::json!({
            "apiVersion": "kinference.buoyant.io/v1alpha1",
            "kind": "InferenceProvider",
            "metadata": {"name": name, "namespace": ns},
            "spec": spec,
        }))
        .expect("a valid InferenceProvider"),
    )
}

/// An `InferencePool` that lists the named worker sets of its namespace.
pub(crate) fn pool(ns: &str, name: &str, worker_sets: &[&str]) -> Arc<InferencePool> {
    pool_with(ns, name, worker_sets, &[])
}

/// An `InferencePool` that lists the named worker sets and providers of its
/// namespace.
pub(crate) fn pool_with(
    ns: &str,
    name: &str,
    worker_sets: &[&str],
    providers: &[&str],
) -> Arc<InferencePool> {
    let kinds = [
        ("InferenceWorkerSet", worker_sets),
        ("InferenceProvider", providers),
    ];
    let destinations: Vec<serde_json::Value> = kinds
        .iter()
        .flat_map(|(kind, names)| {
            names
                .iter()
                .map(move |name| serde_json::json!({"kind": kind, "name": name}))
        })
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
    index_with(pools, worker_sets, &[])
}

/// The release namespace of every snapshot that the fixtures build.
pub(crate) const RELEASE_NAMESPACE: &str = "prod";

/// The listed snapshot of `pools` over `worker_sets` and `providers`.
pub(crate) fn index_with(
    pools: &[Arc<InferencePool>],
    worker_sets: &[(Arc<InferenceWorkerSet>, Option<PoolId>)],
    providers: &[Arc<InferenceProvider>],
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
        providers,
        Some(RELEASE_NAMESPACE),
        &by_key,
        &RejectionIndex::new(),
    )
}

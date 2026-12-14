//! The Kubernetes control plane for CRD-driven routing policy.
//!
//! The resource types and the pure policy logic live in the
//! `kinference-policy` crate, shared with `kinfctl`. Import them as
//! `kinference_policy::…`. This module holds only the code that talks to the
//! API server:
//!
//! - `gateway_backends`: the `GatewayBackend` watch that fills the config
//!   stream's store.
//! - `secrets`: the Secret watch that fills the config stream's store.
//! - `store`: the reflectors that feed `resolve`, and the published snapshot.
//! - `worker_sets`: `InferenceWorkerSet` to `WorkerSetSpec`, the watch that
//!   reconciles them, and the store of rejected sets.
//! - `status`: publishes `status` on the policy resources.
//! - `binding`: publishes one `BackendBinding` per pool, so a gateway can
//!   resolve an `InferencePool` backendRef it has no schema for.

use serde::Deserialize;

pub mod binding;
pub mod gateway_backends;
pub mod secrets;
pub mod status;
pub mod store;
pub mod worker_sets;

/// `policy`: routing policy from `kinference.buoyant.io` CRDs.
#[derive(Debug, Clone, Deserialize)]
pub struct PolicyConfig {
    /// Watch the CRDs and honor `PickRequest.inference_pool`. When off, a
    /// pool-naming request falls back to model-based routing. Requires the RBAC
    /// in `charts/kinference/templates/rbac.yaml`.
    #[serde(default)]
    pub enabled: bool,
    /// Namespace to watch; `None` watches all.
    #[serde(default)]
    pub namespace: Option<String>,
    /// Publish one `BackendBinding` per `InferencePool`.
    #[serde(default = "default_true")]
    pub backend_bindings: bool,
}

fn default_true() -> bool {
    true
}

// Not derived, so `backend_bindings` defaults to true like an absent `policy` section.
impl Default for PolicyConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            namespace: None,
            backend_bindings: default_true(),
        }
    }
}

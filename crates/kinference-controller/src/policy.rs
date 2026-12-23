//! The Kubernetes control plane for CRD-driven routing policy.
//!
//! The resource types and `resolve` live in the `kinference-resources`
//! crate, shared with `kinfctl`. The policy engine and the resolved types
//! live in `kinference-policy`. This module holds only the code that talks
//! to the API server:
//!
//! - `secrets`: the Secret watch that fills the config stream's store.
//! - `store`: the reflectors that feed `resolve`, and the published snapshot.
//! - `worker_sets`: `InferenceWorkerSet` to `WorkerSetSpec`, the watch that
//!   reconciles them, and the store of rejected sets.
//! - `status`: publishes `status` on the policy resources.

use serde::Deserialize;

pub mod secrets;
pub mod status;
pub mod store;
pub mod worker_sets;

/// `policy`: routing policy from `kinference.buoyant.io` CRDs.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct PolicyConfig {
    /// Watch the CRDs and resolve `InferencePool`s and their policies. The
    /// config stream needs it on. Requires the RBAC
    /// in `charts/kinference/templates/rbac.yaml`.
    #[serde(default)]
    pub enabled: bool,
    /// Namespace to watch; `None` watches all. Must be the release
    /// namespace when set.
    #[serde(default)]
    pub namespace: Option<String>,
    /// The release namespace, whose oldest pool the release serves. `None`
    /// reads the pod's namespace.
    #[serde(default)]
    pub pool_namespace: Option<String>,
}

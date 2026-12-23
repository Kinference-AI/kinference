//! The `kinference.buoyant.io/v1alpha1` resources, and everything that reads
//! a resource object without a cluster. The control plane and `kinfctl` use
//! this crate. No crate of gatewayd depends on it, so gatewayd builds no
//! `kube`.
//!
//! - [`crd`]: the resource types. `charts/kinference-crds/templates/*.yaml` is
//!   the source of truth.
//! - `resolve`: the resources to the resolved snapshot, as a pure function.
//! - `rejection`: why a worker set produced no pool.
//! - `backend`: the checks of a backend's URL, TLS settings and credential
//!   settings.
//! - `lint`: name checks against the pools that a policy serves.
//! - `check`: validation of manifests before they are applied, behind
//!   `kinfctl check`.
//! - `secrets`: the Secrets that the config stream reads, and their store.

pub mod backend;
pub mod check;
pub mod crd;
pub mod lint;
pub mod rejection;
pub mod resolve;
pub mod secrets;

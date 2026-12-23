//! Rust types for the `kinference.buoyant.io/v1alpha1` custom resources, plus
//! the parts of the Gateway API that kinference reads. The spec of an
//! `InferencePolicy` and the types that the data plane reads are in
//! [`kinference_policy::spec`].
//!
//! These mirror `charts/kinference-crds/templates/*.yaml`, which is the source
//! of truth; no schema is generated from these types.
//!
//! Fields the schema requires are often `Option` here: `kube::runtime::watcher`
//! deserializes list pages wholesale, so one nonconforming object (applied with
//! `--validate=false`, or predating a schema change) would fail the whole page.
//! The router enforces them instead and reports violations in status.
//!
//! Status lists don't use `skip_serializing_if = "Vec::is_empty"`: status is
//! written as a JSON merge patch, where an omitted key is left unchanged, so an
//! empty list must serialize as `[]` to clear it. Lists nested inside another
//! array may still skip, since the parent array is replaced wholesale.
//!
//! Each status's `state` is a comma-separated string for a printer column: the
//! primary verdict, then any qualifiers that apply. It is a string because a
//! `[*]` printer column renders only the first array element, and it is never
//! empty once written, so a blank column means no status was written.

use std::borrow::Cow;

use kube::CustomResource;
use kube::core::{NamespaceResourceScope, ObjectMeta};
use serde::{Deserialize, Serialize};

use kinference_policy::spec::{
    ApiFormat, InferencePolicySpec, LabelSelector, ModelAlias, ProviderModel,
};

// ---------------------------------------------------------------------------
// InferenceWorkerSet
// ---------------------------------------------------------------------------

/// A set of local model-server pods, named indirectly through the Service that
/// fronts them.
///
/// A Service rather than a pod selector, so discovery can rely on its
/// EndpointSlices' `ready` state: a terminating endpoint keeps its in-flight
/// requests but gets no new ones.
#[derive(CustomResource, Clone, Debug, Default, Deserialize, Serialize)]
#[kube(
    group = "kinference.buoyant.io",
    version = "v1alpha1",
    kind = "InferenceWorkerSet",
    plural = "inferenceworkersets",
    shortname = "iws",
    namespaced,
    status = "InferenceWorkerSetStatus",
    schema = "disabled"
)]
#[serde(rename_all = "camelCase")]
pub struct InferenceWorkerSetSpec {
    /// The Service fronting these model servers, in the set's namespace.
    pub service_ref: ServiceRef,
    /// Which profile in kinference's config supplies this set's predictor
    /// coefficients, picker policy, and tokenize mode.
    ///
    /// Required by the schema; see the module docs for why it is `Option`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    /// Where Prometheus metrics are served, if not on the OpenAI port.
    ///
    /// Unset uses the port named `metrics` if the Service has one, else
    /// `serviceRef.port`. vLLM and SGLang both serve `/metrics` on the OpenAI
    /// port.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metrics_port: Option<IntOrString>,
    /// Where these servers publish KV cache events, on the same Service as
    /// [`Self::service_ref`]. Without events there is no prefix model, so
    /// `prefixCacheHitRatio` is 0 everywhere and `predictedTTFT` loses most of
    /// its accuracy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kv_events: Option<KvEvents>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_discovery: Option<ModelDiscovery>,
    /// Optional aliases. Two entries sharing an alias declare their upstream
    /// models interchangeable, so a request for that alias fans out into
    /// multiple candidates.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub models: Vec<ModelAlias>,
    /// The namespaces whose pools may name this set, besides its own.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_namespaces: Vec<String>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceRef {
    pub name: String,
    /// The OpenAI API's Service port name (preferred) or number.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<IntOrString>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct KvEvents {
    /// Port name or number on `serviceRef`'s Service, for the publish socket.
    ///
    /// Required by the schema; see the module docs for why it is `Option`.
    /// Rejected as `KvEventsMissingPort` when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<IntOrString>,
    /// The engine's ZMQ event replay socket, read at startup to recover events
    /// published before the router connected.
    ///
    /// Unset uses the port named `kv-replay` if the Service has one, and
    /// otherwise disables replay: an endpoint's existing cache contents stay
    /// invisible until they are re-stored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replay_port: Option<IntOrString>,
}

/// Minimal stand-in for `k8s.io/apimachinery` `IntOrString`.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(untagged)]
pub enum IntOrString {
    Int(i64),
    Str(String),
}

impl IntOrString {
    /// The port name, when the reference used one.
    pub fn as_name(&self) -> Option<&str> {
        match self {
            IntOrString::Str(s) => Some(s.as_str()),
            IntOrString::Int(_) => None,
        }
    }

    /// The port number, when the reference used one or a numeric string.
    pub fn as_number(&self) -> Option<u16> {
        match self {
            IntOrString::Int(n) => u16::try_from(*n).ok(),
            IntOrString::Str(s) => s.parse().ok(),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelDiscovery {
    #[serde(default = "default_discovery_mode")]
    pub mode: ModelDiscoveryMode,
    /// Duration string (`30s`, `1m`).
    #[serde(default = "default_models_interval")]
    pub interval: String,
}

impl Default for ModelDiscovery {
    fn default() -> Self {
        Self {
            mode: default_discovery_mode(),
            interval: default_models_interval(),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub enum ModelDiscoveryMode {
    /// Poll `/v1/models` on each ready endpoint.
    #[default]
    Endpoint,
    /// Trust `spec.models` alone; no polling.
    Static,
}

fn default_discovery_mode() -> ModelDiscoveryMode {
    ModelDiscoveryMode::Endpoint
}
fn default_models_interval() -> String {
    "30s".to_string()
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InferenceWorkerSetStatus {
    /// See the module docs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[serde(default)]
    pub models: Vec<WorkerSetModelStatus>,
    /// Pools listing this set in `spec.destinations`, sorted.
    ///
    /// Empty doesn't mean unreachable: a `Pick` naming no pool can still route
    /// here. It means no pool-scoped policy applies.
    #[serde(default)]
    pub referenced_by: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoints: Option<EndpointCounts>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kv_events: Option<KvEventsStatus>,
    #[serde(default)]
    pub conditions: Vec<Condition>,
}

/// Whether a prefix model exists for this set. Otherwise invisible, since a
/// set with no event stream still serves traffic.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct KvEventsStatus {
    /// Mirrors `spec.kvEvents` being set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub configured: Option<bool>,
    /// Endpoints kinference has received KV events from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subscribed_endpoints: Option<i64>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkerSetModelStatus {
    /// What this set's engines report on `/v1/models`.
    ///
    /// One entry per distinct model, so LoRA adapters and multiple
    /// `--served-model-name` values each get one, and `ready_endpoints` shows a
    /// partial rollout.
    pub upstream_name: String,
    /// Client-facing names `spec.models` maps onto this one, if any.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ready_endpoints: Option<i64>,
    /// Effective context window (vLLM `max_model_len`), as a range since
    /// endpoints may disagree mid-rollout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<ContextWindow>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub struct ContextWindow {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<i64>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
pub struct EndpointCounts {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ready: Option<i64>,
}

// ---------------------------------------------------------------------------
// InferenceProvider
// ---------------------------------------------------------------------------

/// A destination outside the cluster: its URL, TLS settings, credential,
/// wire format and model aliasing.
///
/// Routing reads neither the URL nor a Secret. A pick names the provider's
/// backend by key, and gatewayd dials the backend that the config stream
/// sent under that key. A missing Secret looks healthy to routing until
/// gatewayd reports an abort.
#[derive(CustomResource, Clone, Debug, Default, Deserialize, Serialize)]
#[kube(
    group = "kinference.buoyant.io",
    version = "v1alpha1",
    kind = "InferenceProvider",
    plural = "inferenceproviders",
    shortname = "infprov",
    namespaced,
    status = "InferenceProviderStatus",
    schema = "disabled"
)]
#[serde(rename_all = "camelCase")]
pub struct InferenceProviderSpec {
    /// Absolute `http` or `https` URL. The scheme decides TLS and the
    /// default port, and a path is prepended to the request path.
    ///
    /// Required by the schema; see the module docs for why it is `Option`.
    #[serde(default, rename = "baseURL", skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    /// Settings for the TLS that an `https` URL implies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<ProviderTls>,
    /// Absent sends no credential.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<ProviderAuth>,
    /// Wire format. A provider receives only the API calls of its format.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api: Option<ApiFormat>,
    /// Path the caller must dispatch on, replacing the one the client sent.
    /// Absent leaves the request line alone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    /// Declared rather than discovered, since kinference can't reach the
    /// vendor's `/v1/models`.
    ///
    /// For a request to span local and remote candidates, a name here must
    /// match what the worker sets expose. Nothing validates that;
    /// `InferencePool.status.models[].servedBy` shows every claim.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub models: Vec<ProviderModel>,
    /// The namespaces whose pools may name this provider, besides its own.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_namespaces: Vec<String>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InferenceProviderStatus {
    /// See the module docs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[serde(default)]
    pub conditions: Vec<Condition>,
}

// ---------------------------------------------------------------------------
// InferencePool
// ---------------------------------------------------------------------------

/// Which destinations traffic may reach, and which policy chooses among them.
///
/// A policy cannot reach a destination the pool does not list, so tenants can
/// own policies while pools stay platform-owned.
#[derive(CustomResource, Clone, Debug, Default, Deserialize, Serialize)]
#[kube(
    group = "kinference.buoyant.io",
    version = "v1alpha1",
    kind = "InferencePool",
    plural = "inferencepools",
    shortname = "infpool",
    namespaced,
    status = "InferencePoolStatus",
    schema = "disabled"
)]
#[serde(rename_all = "camelCase")]
pub struct InferencePoolSpec {
    /// Omit to mean every `InferenceWorkerSet` in this namespace.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub destinations: Vec<Destination>,
    /// At most one policy. Omitting it means "serve every request as asked".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub policy_ref: Option<PolicyRef>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Destination {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Exactly one of `name` or `selector` is set (admission-enforced).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selector: Option<LabelSelector>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PolicyRef {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    pub name: String,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InferencePoolStatus {
    /// See the module docs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub destination_count: Option<i64>,
    #[serde(default)]
    pub conditions: Vec<Condition>,
    /// What traffic on this pool can reach, aggregated across destinations.
    #[serde(default)]
    pub models: Vec<PoolModelStatus>,
    #[serde(default)]
    pub unresolved_destinations: Vec<UnresolvedDestination>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolModelStatus {
    pub name: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub served_by: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<ContextWindow>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UnresolvedDestination {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Why it didn't resolve: `NotFound`, `NoMatchingPool`, etc.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

/// `metav1.Condition`, with the timestamp as a string.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Condition {
    pub r#type: String,
    /// `"True"` | `"False"` | `"Unknown"`.
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observed_generation: Option<i64>,
    pub last_transition_time: String,
    pub reason: String,
    pub message: String,
}

// ---------------------------------------------------------------------------
// InferencePolicy
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InferencePolicyStatus {
    /// `InForce` or `NotReferenced`, then `HasWarnings` if there are any. See
    /// the module docs. Warnings don't affect the `Accepted` condition.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state: Option<String>,
    /// Pools whose `policyRef` names this policy. Empty means nothing routes
    /// through it.
    #[serde(default)]
    pub referenced_by: Vec<String>,
    #[serde(default)]
    pub warnings: Vec<String>,
    #[serde(default)]
    pub conditions: Vec<Condition>,
}

/// How to choose, given the worker sets an `InferencePool` allows. The only
/// object a tenant needs write access to.
///
/// Written by hand, because the data plane reads [`InferencePolicySpec`] and
/// a derive on the spec would give the data plane `kube`.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct InferencePolicy {
    pub metadata: ObjectMeta,
    pub spec: InferencePolicySpec,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<InferencePolicyStatus>,
}

impl kube::Resource for InferencePolicy {
    type DynamicType = ();
    type Scope = NamespaceResourceScope;

    fn kind(_: &()) -> Cow<'_, str> {
        "InferencePolicy".into()
    }

    fn group(_: &()) -> Cow<'_, str> {
        "kinference.buoyant.io".into()
    }

    fn version(_: &()) -> Cow<'_, str> {
        "v1alpha1".into()
    }

    fn plural(_: &()) -> Cow<'_, str> {
        "inferencepolicies".into()
    }

    fn meta(&self) -> &ObjectMeta {
        &self.metadata
    }

    fn meta_mut(&mut self) -> &mut ObjectMeta {
        &mut self.metadata
    }
}

// ---------------------------------------------------------------------------
// The backend fields of an InferenceProvider
// ---------------------------------------------------------------------------
//
// Enums are strings here and every field is optional, so one nonconforming
// object can't fail the list. `backend::validate` checks the values.

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderTls {
    /// A Secret in the provider's namespace whose `tls.crt` is the only trust
    /// root. Absent uses the platform trust store.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca: Option<LocalSecretReference>,
    /// Absent uses the host of `baseURL`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sni: Option<String>,
    /// `h2` or `http/1.1`, in preference order. Absent offers both, and an
    /// empty list offers no ALPN.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alpn: Option<Vec<String>>,
    #[serde(default)]
    pub insecure_skip_verify: bool,
}

/// `type` names the scheme, and the field of the same name holds it.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderAuth {
    /// `ApiKey` or `OAuth2`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub r#type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key: Option<ProviderApiKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oauth2: Option<ProviderOAuth2>,
}

/// A credential that gatewayd sends verbatim in one header.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderApiKey {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret_ref: Option<SecretKeyReference>,
    /// Absent sends `Authorization`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub header: Option<String>,
    /// Absent sends `Bearer `. An empty string sends the credential bare.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
}

/// The OAuth2 client-credentials grant.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderOAuth2 {
    #[serde(default, rename = "tokenURL", skip_serializing_if = "Option::is_none")]
    pub token_url: Option<String>,
    #[serde(default, rename = "clientID", skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_secret_ref: Option<SecretKeyReference>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scopes: Vec<String>,
    /// `ClientSecretBasic` or `ClientSecretPost`. Absent is Basic.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_auth_method: Option<String>,
}

/// A Secret in the referring object's namespace.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct LocalSecretReference {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

/// One data key of a Secret in the referring object's namespace.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct SecretKeyReference {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
}

#[cfg(test)]
mod tests;

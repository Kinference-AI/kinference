//! What `resolve` produces, in types that both processes read. Nothing here
//! names a Kubernetes crate.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;

use super::compile::CompiledPolicy;
use super::spec::{ApiFormat, BackendType, InferencePolicySpec, ModelAlias, ProviderModel};
use super::{ApiCall, PoolId};

/// The spec fields that name a Secret, as [`SecretRef::field`] gives them.
pub const CA_FIELD: &str = "tls.ca";
pub const API_KEY_SECRET_FIELD: &str = "auth.apiKey.secretRef";
pub const OAUTH2_SECRET_FIELD: &str = "auth.oauth2.clientSecretRef";

/// A provider's backend after validation, with every default filled in.
/// Holds Secret names and data keys, never a value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderBackend {
    pub host: String,
    pub port: u16,
    /// Empty for a URL without a path, and for `/`.
    pub path_prefix: String,
    /// `Some` exactly when `baseURL` is `https`.
    pub tls: Option<BackendTls>,
    pub auth: Option<BackendAuth>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackendTls {
    /// The name of a Secret in the backend's namespace.
    pub ca: Option<String>,
    pub sni: Option<String>,
    /// In preference order. Empty offers no ALPN.
    pub alpn: Vec<Alpn>,
    pub insecure_skip_verify: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Alpn {
    H2,
    Http11,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BackendAuth {
    ApiKey {
        secret: SecretKeyRef,
        /// A valid header name, in the operator's spelling.
        header: String,
        /// Empty sends the credential bare.
        prefix: String,
    },
    OAuth2 {
        token_url: String,
        client_id: String,
        secret: SecretKeyRef,
        scopes: Vec<String>,
        client_auth_method: ClientAuthMethod,
    },
}

/// One data key of a Secret in the backend's namespace. Neither is empty.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecretKeyRef {
    pub name: String,
    pub key: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientAuthMethod {
    ClientSecretBasic,
    ClientSecretPost,
}

/// One Secret that a backend names, in the backend's namespace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SecretRef<'a> {
    /// The spec field, such as `tls.ca` or `auth.apiKey.secretRef`.
    pub field: &'static str,
    pub name: &'a str,
    /// `None` for a CA, which is the Secret's certificate chain.
    pub key: Option<&'a str>,
}

impl ProviderBackend {
    /// The CA of `tls` and the credential of `auth`, for each one that is
    /// set.
    pub fn secret_refs(&self) -> impl Iterator<Item = SecretRef<'_>> {
        let ca = self.tls.as_ref().and_then(|tls| tls.ca.as_deref());
        let ca = ca.map(|name| SecretRef {
            field: CA_FIELD,
            name,
            key: None,
        });
        let credential = self.auth.as_ref().map(|auth| {
            let (field, secret) = match auth {
                BackendAuth::ApiKey { secret, .. } => (API_KEY_SECRET_FIELD, secret),
                BackendAuth::OAuth2 { secret, .. } => (OAUTH2_SECRET_FIELD, secret),
            };
            SecretRef {
                field,
                name: &secret.name,
                key: Some(&secret.key),
            }
        });
        ca.into_iter().chain(credential)
    }
}

/// Why a spec gives no backend.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InvalidBackend {
    /// Absent, or not an absolute `http` or `https` URL with a host, a
    /// nonzero port and no query.
    BaseUrl,
    /// A `tls` block on an `http` URL.
    TlsWithoutHttps,
    Alpn(String),
    /// A `tls.ca` without a name.
    CaRef,
    /// Absent, or neither `ApiKey` nor `OAuth2`.
    AuthType,
    /// `auth.type` names a scheme whose block is absent.
    AuthBlock(&'static str),
    /// A secret reference without a name or a key, by its field.
    SecretRef(&'static str),
    /// Not an HTTP header name.
    Header(String),
    /// Absent, or not an absolute `http` or `https` URL.
    TokenUrl,
    ClientId,
    ClientAuthMethod(String),
}

impl fmt::Display for InvalidBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BaseUrl => write!(f, "baseURL is not an absolute http or https URL"),
            Self::TlsWithoutHttps => write!(f, "tls needs an https baseURL"),
            Self::Alpn(alpn) => write!(f, "tls.alpn holds {alpn:?}"),
            Self::CaRef => write!(f, "tls.ca has no name"),
            Self::AuthType => write!(f, "auth.type is neither ApiKey nor OAuth2"),
            Self::AuthBlock(block) => write!(f, "auth.{block} is absent"),
            Self::SecretRef(field) => write!(f, "{field} needs a name and a key"),
            Self::Header(header) => write!(f, "auth.apiKey.header {header:?} is not a header name"),
            Self::TokenUrl => write!(
                f,
                "auth.oauth2.tokenURL is not an absolute http or https URL"
            ),
            Self::ClientId => write!(f, "auth.oauth2.clientID is empty"),
            Self::ClientAuthMethod(method) => {
                write!(f, "auth.oauth2.clientAuthMethod is {method:?}")
            }
        }
    }
}

/// `(namespace, name)`.
pub type ObjKey = (String, String);

/// Why a destination didn't resolve. Mirrors
/// `status.unresolvedDestinations[].reason`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UnresolvedReason {
    /// The named `InferenceWorkerSet` doesn't exist.
    NotFound,
    /// It exists, but kinference has no pool for it. Usually transient: the set
    /// was just created and the reconcile hasn't run yet.
    NoMatchingPool,
    /// It names a routing profile the router does not define, which is fixed in
    /// the router's config rather than the CR.
    UnknownProfile,
    /// `kind` was absent, or something other than `InferenceWorkerSet` or
    /// `InferenceProvider`.
    UnsupportedKind,
    /// Two destinations of different kinds have the same name, which
    /// `backends.names` and `order` couldn't tell apart.
    AmbiguousName,
    /// A destination in another namespace matched no object whose
    /// `allowedNamespaces` lists the pool's namespace. The reason also covers
    /// a missing object, so a pool learns nothing about a namespace that gave
    /// it no consent.
    CrossNamespaceNotGranted,
    /// The object is missing a field kinference needs to route to it.
    Incomplete,
    /// An `InferenceProvider` declared a wire format that no API call uses.
    ///
    /// The schema also forbids these, but an object that predates it or
    /// bypassed validation must still deserialize, so `ApiFormat` keeps every
    /// variant and they are refused here.
    UnsupportedApiFormat,
    /// An `InferenceProvider` whose `baseURL`, `tls` or `auth` gives no
    /// backend. The inner value names the field.
    InvalidBackend(InvalidBackend),
}

impl UnresolvedReason {
    pub fn as_str(&self) -> &'static str {
        match self {
            UnresolvedReason::NotFound => "NotFound",
            UnresolvedReason::NoMatchingPool => "NoMatchingPool",
            UnresolvedReason::UnknownProfile => "UnknownProfile",
            UnresolvedReason::UnsupportedKind => "UnsupportedKind",
            UnresolvedReason::AmbiguousName => "AmbiguousName",
            UnresolvedReason::CrossNamespaceNotGranted => "CrossNamespaceNotGranted",
            UnresolvedReason::Incomplete => "Incomplete",
            UnresolvedReason::UnsupportedApiFormat => "UnsupportedApiFormat",
            UnresolvedReason::InvalidBackend(_) => "InvalidBackend",
        }
    }
}

/// Why a pool's `policyRef` did not resolve.
///
/// Distinct because the fixes differ: a missing `InferencePolicy`, or a
/// `policyRef` naming the wrong kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DanglingPolicy {
    /// No `InferencePolicy` by that name in the pool's own namespace. The
    /// lookup is same-namespace only.
    NotFound { name: String },
    /// `group`/`kind` name something that is not a `kinference.buoyant.io`
    /// `InferencePolicy`.
    WrongKind {
        name: String,
        group: String,
        kind: String,
    },
}

impl DanglingPolicy {
    pub fn name(&self) -> &str {
        match self {
            Self::NotFound { name } | Self::WrongKind { name, .. } => name,
        }
    }
}

#[derive(Debug, Clone)]
pub struct Unresolved {
    pub kind: String,
    pub name: String,
    /// Namespace of the object that the destination named. `None` for a
    /// placeholder name such as `<selector>`. Not published.
    pub namespace: Option<String>,
    /// UID of the offending object, when it exists. Used as a status cache key;
    /// not published.
    pub uid: Option<String>,
    pub reason: UnresolvedReason,
}

/// An `InferenceWorkerSet` that resolved to a kinference pool.
#[derive(Debug, Clone)]
pub struct ResolvedWorkerSet {
    /// The worker set's own name; `backend.name` in policy predicates.
    pub name: String,
    pub namespace: String,
    /// Object labels, for `backends.selector.matchLabels`.
    pub labels: BTreeMap<String, String>,
    /// The pool this worker set became.
    pub pool_id: PoolId,
    pub service_name: String,
    /// Whether `spec.kvEvents` was declared. Can't be inferred at runtime,
    /// since a missing publisher looks like an idle one.
    pub kv_events_declared: bool,
    /// `spec.models` aliases. Empty means every discovered model is routable
    /// under the exact name `/v1/models` reports.
    pub aliases: Vec<ModelAlias>,
}

impl ResolvedWorkerSet {
    /// Upstream model names this set could serve for a canonical (client-facing)
    /// name.
    ///
    /// Aliases are additive: the canonical name itself stays routable. Two rows
    /// sharing an alias yield two upstreams, i.e. two candidates. Whether an
    /// upstream is actually served is checked later against the worker
    /// registry.
    pub fn upstreams_for(&self, canonical: &str) -> Vec<String> {
        let mut out: Vec<String> = self
            .aliases
            .iter()
            .filter(|m| {
                m.name.as_deref() == Some(canonical) || m.aliases.iter().any(|a| a == canonical)
            })
            .filter_map(|m| m.name.clone())
            .collect();
        if !out.iter().any(|u| u == canonical) {
            out.push(canonical.to_string());
        }
        out
    }

    /// Every client-facing name declared for `upstream`, sorted.
    ///
    /// Unlike [`Self::canonical_for`], returns all of them, or none.
    pub fn aliases_for(&self, upstream: &str) -> Vec<String> {
        let mut out: Vec<String> = self
            .aliases
            .iter()
            .filter(|m| m.name.as_deref() == Some(upstream))
            .flat_map(|m| m.aliases.iter().cloned())
            .collect();
        out.sort();
        out.dedup();
        out
    }

    /// The first alias declared for an upstream name, or the upstream name
    /// itself.
    pub fn canonical_for(&self, upstream: &str) -> String {
        self.aliases
            .iter()
            .find(|m| m.name.as_deref() == Some(upstream))
            .and_then(|m| m.aliases.first().cloned())
            .unwrap_or_else(|| upstream.to_string())
    }
}

/// The first upstream among the alias tables of `destinations` that
/// `is_served` accepts. Never returns `canonical` itself.
pub fn first_served_upstream(
    destinations: &[&ResolvedWorkerSet],
    canonical: &str,
    is_served: impl Fn(&str) -> bool,
) -> Option<String> {
    destinations
        .iter()
        .flat_map(|d| d.upstreams_for(canonical))
        .find(|u| u != canonical && is_served(u))
}

/// An `InferenceProvider` that resolved far enough to route to.
///
/// That only means the provider is well-formed. `resolve` reads no Secret
/// and dials nothing, so whether the backend works arrives as caller
/// feedback.
#[derive(Debug, Clone)]
pub struct ResolvedProvider {
    /// The provider's own name; `backend.name` in policy predicates.
    pub name: String,
    pub namespace: String,
    /// The object's UID, part of the status writer's cache key.
    pub uid: Option<String>,
    /// Object labels, for `backends.selector.matchLabels`.
    pub labels: BTreeMap<String, String>,
    /// `None` only in gatewayd, which receives the dial settings beside the
    /// provider.
    /// Boxed to keep a destination small.
    pub backend: Option<Box<ProviderBackend>>,
    /// `spec.api`: `OpenAI` or `Anthropic`.
    pub api: ApiFormat,
    /// `spec.path`: the path the caller dispatches on instead of the one the
    /// client sent. `None` leaves the request line alone. Not validated beyond
    /// emptiness.
    pub path: Option<String>,
    /// Declared model table, since there is no `/v1/models` to poll.
    pub models: Vec<ProviderModel>,
}

impl ResolvedProvider {
    /// Whether this provider speaks the format of `api_call`.
    pub fn speaks(&self, api_call: ApiCall) -> bool {
        match api_call {
            ApiCall::ChatCompletions => self.api == ApiFormat::OpenAI,
            ApiCall::Messages | ApiCall::MessagesCountTokens => self.api == ApiFormat::Anthropic,
        }
    }

    /// `(name, context_window)` for a requested name, one per matching row.
    pub fn upstreams_for(&self, canonical: &str) -> Vec<(String, Option<u32>)> {
        self.models
            .iter()
            .filter(|m| {
                // The vendor's own name matches without an alias.
                m.name.as_deref() == Some(canonical) || m.aliases.iter().any(|a| a == canonical)
            })
            .filter_map(|m| m.name.clone().map(|n| (n, m.context_window)))
            .collect()
    }

    /// The client-facing aliases that this provider declares for `upstream`, sorted.
    pub fn aliases_for(&self, upstream: &str) -> Vec<String> {
        let mut out: Vec<String> = self
            .models
            .iter()
            .filter(|m| m.name.as_deref() == Some(upstream))
            .flat_map(|m| m.aliases.iter().cloned())
            .collect();
        out.sort();
        out.dedup();
        out
    }

    /// Every client-facing name this provider serves, sorted.
    pub fn served_names(&self) -> Vec<String> {
        let mut out: Vec<String> = self
            .models
            .iter()
            .filter_map(|m| m.name.clone())
            .chain(self.models.iter().flat_map(|m| m.aliases.iter().cloned()))
            .collect();
        out.sort();
        out.dedup();
        out
    }
}

/// A destination a pool lists, of either class.
///
/// An enum rather than a trait, since most routing signals exist for only one
/// class and callers must handle which one they have.
#[derive(Debug, Clone)]
pub enum ResolvedDestination {
    Local(ResolvedWorkerSet),
    Provider(ResolvedProvider),
}

impl ResolvedDestination {
    /// The name a policy's `backends.names` or `order` would use.
    pub fn name(&self) -> &str {
        match self {
            Self::Local(w) => &w.name,
            Self::Provider(p) => &p.name,
        }
    }

    pub fn namespace(&self) -> &str {
        match self {
            Self::Local(w) => &w.namespace,
            Self::Provider(p) => &p.namespace,
        }
    }

    pub fn labels(&self) -> &BTreeMap<String, String> {
        match self {
            Self::Local(w) => &w.labels,
            Self::Provider(p) => &p.labels,
        }
    }

    pub fn backend_type(&self) -> BackendType {
        match self {
            Self::Local(_) => BackendType::Local,
            Self::Provider(_) => BackendType::Provider,
        }
    }

    pub fn as_local(&self) -> Option<&ResolvedWorkerSet> {
        match self {
            Self::Local(w) => Some(w),
            Self::Provider(_) => None,
        }
    }

    pub fn as_provider(&self) -> Option<&ResolvedProvider> {
        match self {
            Self::Provider(p) => Some(p),
            Self::Local(_) => None,
        }
    }

    /// The CR kind, for `status.unresolvedDestinations[].kind` and logs.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Local(_) => "InferenceWorkerSet",
            Self::Provider(_) => "InferenceProvider",
        }
    }
}

/// One `InferencePolicy`, compiled, whether or not anything routes through it.
///
/// Held separately from the pools so unreferenced policies get status too.
#[derive(Debug, Clone)]
pub struct ResolvedPolicy {
    pub namespace: String,
    pub name: String,
    /// The object's UID, part of the status writer's cache key.
    pub uid: Option<String>,
    /// For `observedGeneration`.
    pub generation: Option<i64>,
    pub policy: Arc<CompiledPolicy>,
    /// The spec exactly as applied, since `CompiledPolicy` is lossy. Shared
    /// with the watcher's store.
    pub spec: Arc<crate::spec::InferencePolicySpec>,
    /// Pools whose `policyRef` names this policy, sorted. Empty means nothing
    /// routes through it.
    pub referenced_by: Vec<String>,
    /// Names in the policy that match nothing in the pools referencing it (the
    /// name lint). Empty when nothing references the policy.
    pub reference_warnings: Vec<crate::warning::PolicyWarning>,
}

impl ResolvedPolicy {
    /// Compile and name warnings, in that order.
    pub fn all_warnings(&self) -> impl Iterator<Item = &crate::warning::PolicyWarning> {
        self.policy.warnings.iter().chain(&self.reference_warnings)
    }
}

/// One `InferenceWorkerSet` in scope, whether or not a pool names it.
///
/// Published for every set the store lists, so unreferenced sets get status
/// too.
#[derive(Debug, Clone)]
pub struct ResolvedWorkerSetEntry {
    pub namespace: String,
    pub name: String,
    /// The object's UID, part of the status writer's cache key.
    pub uid: Option<String>,
    /// For `observedGeneration`.
    pub generation: Option<i64>,
    /// `Ok` once the set bound to a live pool; `Err` is why it did not.
    pub bound: Result<ResolvedWorkerSet, UnresolvedReason>,
    /// Pools that route to this set, sorted. Empty doesn't mean unreachable;
    /// see `InferenceWorkerSetStatus`.
    pub referenced_by: Vec<String>,
}

/// How a pool fared against the other pools of the release namespace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Acceptance {
    Accepted,
    /// Holds the name of the accepted pool.
    Conflicted(String),
    OutsideReleaseNamespace,
}

/// One `InferencePool`, fully resolved.
#[derive(Debug, Clone)]
pub struct ResolvedPool {
    pub namespace: String,
    pub name: String,
    pub acceptance: Acceptance,
    /// The object's UID, part of the status writer's cache key.
    pub uid: Option<String>,
    /// The revision this snapshot was built from, for the freshness check
    /// against the resource version that the caller of the pick holds.
    pub resource_version: String,
    pub generation: Option<i64>,
    /// Compiled policy, or the implicit serve-as-asked policy when `policyRef`
    /// is absent.
    pub policy: Arc<CompiledPolicy>,
    /// The spec that `policy` was compiled from. `None` when the pool serves
    /// each request as asked.
    pub policy_source: Option<Arc<InferencePolicySpec>>,
    /// `policyRef` did not resolve, and why. The pool still serves without a
    /// policy (fail-open), with `ResolvedRefs=False`.
    pub dangling_policy: Option<DanglingPolicy>,
    /// Destinations kinference can route to, of either class. A policy cannot
    /// reach anything outside this list.
    pub destinations: Vec<ResolvedDestination>,
    pub unresolved: Vec<Unresolved>,
}

impl ResolvedPool {
    /// Look up a destination by the name a policy would use. Unambiguous,
    /// since collisions are rejected as [`UnresolvedReason::AmbiguousName`].
    pub fn backend(&self, name: &str) -> Option<&ResolvedDestination> {
        self.destinations.iter().find(|d| d.name() == name)
    }

    /// Local destinations only, for the callers that genuinely need a pool.
    pub fn local_destinations(&self) -> impl Iterator<Item = &ResolvedWorkerSet> {
        self.destinations.iter().filter_map(|d| d.as_local())
    }
}

/// Immutable snapshot of all resolved pools.
#[derive(Debug, Default)]
pub struct PolicyIndex {
    pools: HashMap<ObjKey, Arc<ResolvedPool>>,
    /// Every `InferencePolicy` in scope, compiled, referenced or not.
    policies: Vec<Arc<ResolvedPolicy>>,
    /// Every `InferenceWorkerSet` in scope, bound or not, referenced or not.
    worker_sets: Vec<Arc<ResolvedWorkerSetEntry>>,
    accepted: Option<ObjKey>,
    /// False only on the initial `Default` snapshot, before every reflector has
    /// completed its first list. Distinguishes "no such pool" from "not listed
    /// yet".
    listed: bool,
}

impl PolicyIndex {
    pub fn lookup(&self, namespace: &str, name: &str) -> Option<&Arc<ResolvedPool>> {
        self.pools.get(&(namespace.to_string(), name.to_string()))
    }

    /// The pool that the release serves. `None` without a release
    /// namespace, and without a pool in it.
    pub fn accepted(&self) -> Option<&Arc<ResolvedPool>> {
        self.pools.get(self.accepted.as_ref()?)
    }

    /// A listed snapshot of what `resolve` produced. The policies and the
    /// worker sets keep the caller's order.
    pub fn new(
        pools: impl IntoIterator<Item = Arc<ResolvedPool>>,
        policies: Vec<Arc<ResolvedPolicy>>,
        worker_sets: Vec<Arc<ResolvedWorkerSetEntry>>,
        accepted: Option<ObjKey>,
    ) -> Self {
        Self {
            policies,
            worker_sets,
            accepted,
            ..Self::from_pools(pools)
        }
    }

    /// A listed snapshot with nothing in it, as in a cluster with no
    /// `InferencePool`s.
    pub fn listed_empty() -> Self {
        Self {
            listed: true,
            ..Default::default()
        }
    }

    /// A listed snapshot of pools that another process resolved. It holds no
    /// policies and no worker set entries.
    pub fn from_pools(pools: impl IntoIterator<Item = Arc<ResolvedPool>>) -> Self {
        Self {
            pools: pools
                .into_iter()
                .map(|p| ((p.namespace.clone(), p.name.clone()), p))
                .collect(),
            listed: true,
            ..Default::default()
        }
    }

    /// Whether this snapshot reflects a completed list of every watched kind.
    /// A `lookup` miss is only meaningful when this is true.
    pub fn listed(&self) -> bool {
        self.listed
    }

    pub fn pools(&self) -> impl Iterator<Item = &Arc<ResolvedPool>> {
        self.pools.values()
    }

    /// Every policy in scope, including ones no pool references.
    pub fn policies(&self) -> impl Iterator<Item = &Arc<ResolvedPolicy>> {
        self.policies.iter()
    }

    /// Every worker set in scope, including ones no pool references and ones
    /// that bound to no pool.
    pub fn worker_sets(&self) -> impl Iterator<Item = &Arc<ResolvedWorkerSetEntry>> {
        self.worker_sets.iter()
    }

    pub fn len(&self) -> usize {
        self.pools.len()
    }

    pub fn is_empty(&self) -> bool {
        self.pools.is_empty()
    }
}

#[cfg(test)]
mod tests;

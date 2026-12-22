//! Resolving the CRDs into the snapshot the pick path reads.
//!
//! [`resolve`] is a free function over the contents of the CRD stores: the
//! router's `store::PolicyWatcher` calls it on every rebuild, and `kinfctl
//! check` calls it over manifests read from disk, so the two agree.
//!
//! An `InferenceWorkerSet` becomes a pool, so a destination naming one is a
//! `(namespace, name)` lookup against the live pool set (see [`PoolIndex`]).
//! A set that was rejected reports why (`UnknownProfile`, `Incomplete`);
//! any other miss is `NoMatchingPool`, normally the
//! brief window before the reconcile runs.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use kube::{Resource, ResourceExt};

use super::backend;
use super::compile::CompiledPolicy;
use super::crd::{InferencePolicy, InferencePool, InferenceProvider, InferenceWorkerSet};
use super::resolved::{InvalidBackend, ProviderBackend};
use super::spec::{ApiFormat, BackendType, InferencePolicySpec, ModelAlias, ProviderModel};
use super::{ApiCall, PoolId};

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
    /// Names in the policy that match nothing in the pools referencing it (see
    /// [`super::lint`]). Empty when nothing references the policy.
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

/// Which pool each worker set became, keyed by namespaced identity. Built from
/// the current pool set on every resolve.
pub type PoolIndex = BTreeMap<super::PoolKey, PoolId>;

/// Why each worker set that produced no pool was refused, as recorded by the
/// router's `worker_sets::desired_pools`.
pub type RejectionIndex = BTreeMap<super::PoolKey, UnresolvedReason>;

/// Project the resolver's rejections into the reasons status reports.
pub fn rejection_index(rejections: &[super::rejection::Rejection]) -> RejectionIndex {
    use super::rejection::RejectReason;
    rejections
        .iter()
        .map(|r| {
            let reason = match r.reason {
                RejectReason::MissingProfile | RejectReason::UnknownProfile { .. } => {
                    UnresolvedReason::UnknownProfile
                }
                // From the pool's side, a set with no Service has no pool.
                RejectReason::MissingServiceRef => UnresolvedReason::NoMatchingPool,
                // The object doesn't say enough to route to, as with a provider
                // missing its `baseURL`.
                RejectReason::ModelMissingName | RejectReason::KvEventsMissingPort => {
                    UnresolvedReason::Incomplete
                }
            };
            (r.key.clone(), reason)
        })
        .collect()
}

/// Rebuild the whole index from the current contents of the CRD stores.
///
/// The release serves the pool of `release_namespace` with the oldest
/// creation timestamp, and among equal timestamps the name that sorts
/// first. A pool without a timestamp sorts after every pool with one.
/// Without a release namespace, every pool is `Accepted` and no pool is
/// served.
pub fn resolve(
    pools: &[Arc<InferencePool>],
    policies: &[Arc<InferencePolicy>],
    worker_sets: &[Arc<InferenceWorkerSet>],
    providers: &[Arc<InferenceProvider>],
    release_namespace: Option<&str>,
    pools_by_key: &PoolIndex,
    rejections: &RejectionIndex,
) -> PolicyIndex {
    let accepted: Option<ObjKey> = release_namespace.and_then(|release| {
        pools
            .iter()
            .filter(|p| p.namespace().as_deref() == Some(release))
            .min_by_key(|p| {
                let created = p.creation_timestamp();
                (created.is_none(), created, p.name_any())
            })
            .map(|p| (release.to_string(), p.name_any()))
    });

    let mut resolved_pools: HashMap<ObjKey, Arc<ResolvedPool>> = HashMap::new();

    // Compile every policy up front, so shared policies compile once and
    // unreferenced ones still report status and warnings.
    let mut compiled: HashMap<ObjKey, (Arc<CompiledPolicy>, Arc<InferencePolicySpec>)> =
        HashMap::new();
    let mut referenced_by: HashMap<ObjKey, Vec<String>> = HashMap::new();
    // Which pools route to which worker set, from the resolved destinations so
    // selectors and the implicit "every set in this namespace" count too.
    let mut ws_referenced_by: HashMap<ObjKey, Vec<String>> = HashMap::new();
    for p in policies {
        let Some(pns) = p.namespace() else { continue };
        let key = (pns, p.name_any());
        compiled.insert(
            key,
            (
                Arc::new(CompiledPolicy::compile(&p.name_any(), &p.spec)),
                Arc::new(p.spec.clone()),
            ),
        );
    }

    for pool in pools {
        let Some(ns) = pool.namespace() else { continue };
        let name = pool.name_any();

        // --- policy -----------------------------------------------------
        //
        // Same-namespace only.
        let (policy, policy_source, dangling_policy) = match pool.spec.policy_ref.as_ref() {
            None => (
                // No policy: serve every request as asked.
                Arc::new(CompiledPolicy::serve_as_asked("<implicit>")),
                None,
                None,
            ),
            Some(pref) => {
                // Omitted `group`/`kind` default to the right values.
                let group = pref.group.as_deref().unwrap_or(POLICY_GROUP);
                let kind = pref.kind.as_deref().unwrap_or(POLICY_KIND);
                if group != POLICY_GROUP || kind != POLICY_KIND {
                    (
                        Arc::new(CompiledPolicy::serve_as_asked("<wrong-kind>")),
                        None,
                        Some(DanglingPolicy::WrongKind {
                            name: pref.name.clone(),
                            group: group.to_string(),
                            kind: kind.to_string(),
                        }),
                    )
                } else {
                    match compiled.get(&(ns.clone(), pref.name.clone())) {
                        Some((policy, spec)) => {
                            referenced_by
                                .entry((ns.clone(), pref.name.clone()))
                                .or_default()
                                .push(name.clone());
                            (policy.clone(), Some(spec.clone()), None)
                        }
                        None => (
                            // Fail open, and report it in status.
                            Arc::new(CompiledPolicy::serve_as_asked("<missing>")),
                            None,
                            Some(DanglingPolicy::NotFound {
                                name: pref.name.clone(),
                            }),
                        ),
                    }
                }
            }
        };

        // --- destinations -----------------------------------------------
        let mut destinations: Vec<ResolvedDestination> = Vec::new();
        let mut unresolved = Vec::new();
        let sets_in = |target_ns: &str| -> Vec<&Arc<InferenceWorkerSet>> {
            worker_sets
                .iter()
                .filter(|w| w.namespace().as_deref() == Some(target_ns))
                .collect()
        };
        let provs_in = |target_ns: &str| -> Vec<&Arc<InferenceProvider>> {
            providers
                .iter()
                .filter(|p| p.namespace().as_deref() == Some(target_ns))
                .collect()
        };

        if pool.spec.destinations.is_empty() {
            // Every `InferenceWorkerSet` in this namespace. Providers must always
            // be named.
            for ws in sets_in(&ns) {
                match bind(ws, pools_by_key, rejections) {
                    Ok(rws) => destinations.push(ResolvedDestination::Local(rws)),
                    Err(reason) => unresolved.push(Unresolved {
                        kind: "InferenceWorkerSet".into(),
                        name: ws.name_any(),
                        namespace: Some(ns.clone()),
                        uid: ws.uid(),
                        reason,
                    }),
                }
            }
        } else {
            for dest in &pool.spec.destinations {
                // `kind` is required and has no default.
                let kind = dest.kind.as_deref().unwrap_or("");
                if kind != "InferenceWorkerSet" && kind != "InferenceProvider" {
                    unresolved.push(Unresolved {
                        kind: if kind.is_empty() {
                            "<unset>".into()
                        } else {
                            kind.to_string()
                        },
                        name: dest.name.clone().unwrap_or_default(),
                        namespace: None,
                        uid: None,
                        reason: UnresolvedReason::UnsupportedKind,
                    });
                    continue;
                }
                let target_ns = dest.namespace.as_deref().unwrap_or(ns.as_str());
                let label = dest.name.clone().unwrap_or_else(|| "<selector>".into());

                // In another namespace, an object that does not list the pool's
                // namespace is invisible to the pool.
                let cross = target_ns != ns.as_str();
                let admits = |allowed: &[String]| !cross || allowed.contains(&ns);

                let matches_selector = |labels: &BTreeMap<String, String>| {
                    dest.selector.as_ref().is_some_and(|sel| {
                        sel.match_labels
                            .iter()
                            .all(|(k, v)| labels.get(k) == Some(v))
                    })
                };

                // Exactly one of name or selector is set (admission-enforced).
                let mut any_matched = false;
                if kind == "InferenceWorkerSet" {
                    for ws in sets_in(target_ns) {
                        let hit = match &dest.name {
                            Some(n) => &ws.name_any() == n,
                            None => matches_selector(&ws.labels().clone().into_iter().collect()),
                        };
                        if !hit || !admits(&ws.spec.allowed_namespaces) {
                            continue;
                        }
                        any_matched = true;
                        push_destination(
                            &mut destinations,
                            &mut unresolved,
                            bind(ws, pools_by_key, rejections).map(ResolvedDestination::Local),
                            "InferenceWorkerSet",
                            &ws.name_any(),
                            ws.namespace(),
                            ws.uid(),
                        );
                    }
                } else {
                    for prov in provs_in(target_ns) {
                        let hit = match &dest.name {
                            Some(n) => &prov.name_any() == n,
                            None => matches_selector(&prov.labels().clone().into_iter().collect()),
                        };
                        if !hit || !admits(&prov.spec.allowed_namespaces) {
                            continue;
                        }
                        any_matched = true;
                        push_destination(
                            &mut destinations,
                            &mut unresolved,
                            resolve_provider(prov).map(ResolvedDestination::Provider),
                            "InferenceProvider",
                            &prov.name_any(),
                            prov.namespace(),
                            prov.uid(),
                        );
                    }
                }
                if !any_matched {
                    unresolved.push(Unresolved {
                        kind: kind.to_string(),
                        name: label,
                        namespace: dest.name.as_ref().map(|_| target_ns.to_string()),
                        uid: None,
                        reason: if cross {
                            UnresolvedReason::CrossNamespaceNotGranted
                        } else {
                            UnresolvedReason::NotFound
                        },
                    });
                }
            }
        }

        for rws in destinations.iter().filter_map(|d| d.as_local()) {
            ws_referenced_by
                .entry((rws.namespace.clone(), rws.name.clone()))
                .or_default()
                .push(name.clone());
        }

        let acceptance = match (release_namespace, &accepted) {
            (None, _) => Acceptance::Accepted,
            (Some(release), _) if release != ns => Acceptance::OutsideReleaseNamespace,
            (Some(_), Some((_, accepted))) if *accepted == name => Acceptance::Accepted,
            (Some(_), Some((_, accepted))) => Acceptance::Conflicted(accepted.clone()),
            (Some(_), None) => unreachable!("a pool of the release namespace is accepted"),
        };
        let resolved = ResolvedPool {
            namespace: ns.clone(),
            name: name.clone(),
            acceptance,
            uid: pool.uid(),
            resource_version: pool.resource_version().unwrap_or_default(),
            generation: pool.meta().generation,
            policy,
            policy_source,
            dangling_policy,
            destinations,
            unresolved,
        };
        resolved_pools.insert((ns, name), Arc::new(resolved));
    }

    // Publish every policy, referenced or not, sorted so the snapshot is stable
    // for the status writer's last-written comparison.
    let mut resolved_policies: Vec<Arc<ResolvedPolicy>> = policies
        .iter()
        .filter_map(|p| {
            let namespace = p.namespace()?;
            let name = p.name_any();
            let key = (namespace.clone(), name.clone());
            let mut referenced_by = referenced_by.remove(&key).unwrap_or_default();
            referenced_by.sort();
            referenced_by.dedup();
            // Names are checked against the pools that use this policy.
            let attached: Vec<&ResolvedPool> = referenced_by
                .iter()
                .filter_map(|pool| resolved_pools.get(&(namespace.clone(), pool.clone())))
                .map(Arc::as_ref)
                .collect();
            let reference_warnings = crate::lint::reference_warnings(&p.spec, &attached).warnings;
            Some(Arc::new(ResolvedPolicy {
                namespace,
                name,
                uid: p.uid(),
                generation: p.meta().generation,
                policy: compiled.get(&key)?.0.clone(),
                spec: compiled.get(&key)?.1.clone(),
                referenced_by,
                reference_warnings,
            }))
        })
        .collect();
    resolved_policies.sort_by(|a, b| (&a.namespace, &a.name).cmp(&(&b.namespace, &b.name)));

    // Publish every worker set, bound or not, referenced or not, sorted like
    // the policies.
    let mut entries: Vec<Arc<ResolvedWorkerSetEntry>> = worker_sets
        .iter()
        .filter_map(|w| {
            let namespace = w.namespace()?;
            let name = w.name_any();
            let key = (namespace.clone(), name.clone());
            let mut referenced_by = ws_referenced_by.remove(&key).unwrap_or_default();
            referenced_by.sort();
            referenced_by.dedup();
            Some(Arc::new(ResolvedWorkerSetEntry {
                namespace,
                name,
                uid: w.uid(),
                generation: w.meta().generation,
                bound: bind(w, pools_by_key, rejections),
                referenced_by,
            }))
        })
        .collect();
    entries.sort_by(|a, b| (&a.namespace, &a.name).cmp(&(&b.namespace, &b.name)));
    // The caller only resolves once every store has listed.
    PolicyIndex::new(
        resolved_pools.into_values(),
        resolved_policies,
        entries,
        accepted,
    )
}

/// Find the pool a worker set became.
///
/// A miss reports the reason recorded when the set was rejected, since this
/// module can't see the router's profiles. With none recorded, it is
/// `NoMatchingPool`.
fn bind(
    ws: &Arc<InferenceWorkerSet>,
    pools_by_key: &PoolIndex,
    rejections: &RejectionIndex,
) -> Result<ResolvedWorkerSet, UnresolvedReason> {
    let namespace = ws.namespace().unwrap_or_default();
    let key = super::PoolKey::namespaced(&namespace, ws.name_any());
    let pool_id = *pools_by_key.get(&key).ok_or_else(|| {
        rejections
            .get(&key)
            .cloned()
            .unwrap_or(UnresolvedReason::NoMatchingPool)
    })?;
    Ok(ResolvedWorkerSet {
        name: ws.name_any(),
        namespace,
        labels: ws.labels().clone().into_iter().collect(),
        pool_id,
        service_name: ws.spec.service_ref.name.clone(),
        kv_events_declared: ws.spec.kv_events.is_some(),
        aliases: ws.spec.models.clone(),
    })
}

/// Add a resolved destination, or record why it did not resolve.
///
/// Also handles duplicates: the same object reached twice is dropped, and
/// different kinds under one name are rejected.
fn push_destination(
    destinations: &mut Vec<ResolvedDestination>,
    unresolved: &mut Vec<Unresolved>,
    resolved: Result<ResolvedDestination, UnresolvedReason>,
    kind: &str,
    name: &str,
    namespace: Option<String>,
    uid: Option<String>,
) {
    let reason = match resolved {
        Ok(d) => {
            match destinations.iter().find(|e| e.name() == d.name()) {
                // Same object reached twice, e.g. by name and by a selector.
                Some(e) if e.kind() == d.kind() => return,
                // Different kinds under one name.
                Some(_) => UnresolvedReason::AmbiguousName,
                None => {
                    destinations.push(d);
                    return;
                }
            }
        }
        Err(reason) => reason,
    };
    unresolved.push(Unresolved {
        kind: kind.to_string(),
        name: name.to_string(),
        namespace,
        uid,
        reason,
    });
}

/// Resolve an `InferenceProvider` to the shallow form kinference routes on.
///
/// Enforces the fields the schema requires: a provider missing its
/// `baseURL`, its `api` or a usable model row is `Incomplete`.
///
/// Whether a Secret exists or the credential works is not checked; that
/// arrives from the caller of the pick as an abort.
fn resolve_provider(prov: &Arc<InferenceProvider>) -> Result<ResolvedProvider, UnresolvedReason> {
    let namespace = prov.namespace().unwrap_or_default();
    let name = prov.name_any();
    if prov.spec.base_url.is_none() {
        return Err(UnresolvedReason::Incomplete);
    }
    let api = prov.spec.api.ok_or(UnresolvedReason::Incomplete)?;
    if !matches!(api, ApiFormat::OpenAI | ApiFormat::Anthropic) {
        return Err(UnresolvedReason::UnsupportedApiFormat);
    }
    let backend = backend::validate(&prov.spec).map_err(UnresolvedReason::InvalidBackend)?;

    // At least one row naming the vendor's model.
    let models: Vec<ProviderModel> = prov
        .spec
        .models
        .iter()
        .filter(|m| m.name.is_some())
        .cloned()
        .collect();
    if models.is_empty() {
        return Err(UnresolvedReason::Incomplete);
    }

    Ok(ResolvedProvider {
        backend: Some(Box::new(backend)),
        name,
        namespace,
        uid: prov.uid(),
        labels: prov.labels().clone().into_iter().collect(),
        api,
        // An empty path means no rewrite. Anything else passes through; the
        // schema's `^/` is the only check.
        path: prov
            .spec
            .path
            .as_deref()
            .map(str::trim)
            .filter(|p| !p.is_empty())
            .map(str::to_string),
        models,
    })
}

pub const POLICY_GROUP: &str = "kinference.buoyant.io";
pub const POLICY_KIND: &str = "InferencePolicy";

#[cfg(test)]
mod tests;

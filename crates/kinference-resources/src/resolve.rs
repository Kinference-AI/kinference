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
use super::crd::{InferencePolicy, InferencePool, InferenceProvider, InferenceWorkerSet};
use kinference_policy::PoolId;
use kinference_policy::compile::CompiledPolicy;
use kinference_policy::resolved::{
    Acceptance, DanglingPolicy, ObjKey, PolicyIndex, ResolvedDestination, ResolvedPolicy,
    ResolvedPool, ResolvedProvider, ResolvedWorkerSet, ResolvedWorkerSetEntry, Unresolved,
    UnresolvedReason,
};
use kinference_policy::spec::{ApiFormat, InferencePolicySpec, ProviderModel};

/// Which pool each worker set became, keyed by namespaced identity. Built from
/// the current pool set on every resolve.
pub type PoolIndex = BTreeMap<kinference_policy::PoolKey, PoolId>;

/// Why each worker set that produced no pool was refused, as recorded by the
/// router's `worker_sets::desired_pools`.
pub type RejectionIndex = BTreeMap<kinference_policy::PoolKey, UnresolvedReason>;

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
    let key = kinference_policy::PoolKey::namespaced(&namespace, ws.name_any());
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

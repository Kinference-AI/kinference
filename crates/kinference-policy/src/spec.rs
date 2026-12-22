//! The spec of an `InferencePolicy`, and the spec types that the resolved
//! snapshot holds. Both processes read these types, so nothing here names a
//! Kubernetes crate.
//!
//! gatewayd deserializes an [`InferencePolicySpec`] from JSON on the config
//! stream, so the serde form of every type under it is a wire contract.
//!
//! A field that the schema requires is often `Option` here. The controller's
//! watch deserializes a list page as a whole, so one nonconforming object
//! would fail the page. The controller enforces the field instead and reports
//! the violation in status.
//!
//! Predicate values (`matches`, `if:`, `drop:`) arrive as untyped
//! `serde_json::Value`, since the value's shape selects the comparison (scalar
//! for equality, array for membership, map for an operator). `super::predicate`
//! compiles them once per policy revision.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Untyped predicate payload, compiled by `super::predicate`.
pub type RawPredicateValue = serde_json::Value;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelAlias {
    /// What this set reports on `/v1/models`, and what gets written into the
    /// outbound body when this candidate wins. Always routable under itself.
    ///
    /// Required by the schema; see the module docs for why it is `Option`.
    /// Rejected as `ModelMissingName` when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Client-facing names that also resolve to [`Self::name`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
}

/// Wire format an upstream speaks.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub enum ApiFormat {
    #[default]
    OpenAI,
    Anthropic,
    Bedrock,
    VertexAI,
    AzureOpenAI,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderModel {
    /// What this vendor calls it: an endpoint name, an ARN, a repo path.
    /// Written into the body when this provider wins, and routable under itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Client-facing names that also resolve to [`Self::name`].
    ///
    /// This is where a name shared with a local worker set goes, so one
    /// request name can reach both.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
    /// Declared, since vendors rarely advertise one. The router never
    /// renders for a provider, so it does not check requests against this
    /// window. A policy can still drop candidates by `contextWindow`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u32>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LabelSelector {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub match_labels: BTreeMap<String, String>,
}

/// How to choose, given the worker sets an `InferencePool` allows. The only
/// object a tenant needs write access to. Rules are first-match-wins in list
/// order.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct InferencePolicySpec {
    /// `ServeLocal` (default) is fail-open. A rule set meant to enumerate must
    /// say `Reject`, or an unlisted tenant is served rather than refused.
    #[serde(default)]
    pub unmatched: Unmatched,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rules: Vec<Rule>,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub enum Unmatched {
    #[default]
    ServeLocal,
    Reject,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Rule {
    pub name: String,
    /// Entries are ORed; fields within one entry are ANDed. No `matches` means
    /// "matches everything".
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub matches: Vec<RequestPredicate>,
    pub route: Route,
}

/// Request-scope predicate. Values are untyped; see the module docs.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RequestPredicate {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<RawPredicateValue>,
    /// The prompt's length in tokens. In a rule's `matches`, the count comes
    /// from one local model that the policy could route to, and which model
    /// is unspecified. It is absent when no local render succeeded. In an
    /// exclusion's `if:`, it is each candidate's own count.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_tokens: Option<RawPredicateValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<RawPredicateValue>,
    /// Always present on the request, so a predicate here always evaluates.
    /// `tenant: ""` matches traffic the caller could not attribute.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant: Option<RawPredicateValue>,
    /// Array-only, over `interactive | batch | deferrable`, as the schema
    /// enforces. Untyped here so a nonconforming value degrades to a warning
    /// rather than failing deserialization of the whole policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub qos: Option<RawPredicateValue>,
    /// A set of opaque tags attached to the request. A scalar means contains,
    /// an array means intersects, `{containsAll: [...]}` means all of them,
    /// and `{not: t}` means `t` is absent. The router sends an empty set for
    /// now.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tag: Option<RawPredicateValue>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Route {
    /// Candidate generation. Defaults to the requested model on every
    /// destination the pool allows.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub consider: Vec<ConsiderGroup>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exclude: Vec<Exclusion>,
    /// Required. Ordered tiers; the first with a surviving candidate wins.
    pub select: Vec<SelectTier>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tie_break: Vec<TieBreak>,
    #[serde(default)]
    pub on_empty: OnEmpty,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsiderGroup {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Shorthand for `backends.type`, as in `SelectTier`; setting both is
    /// admission-rejected.
    #[serde(default, rename = "type", skip_serializing_if = "Option::is_none")]
    pub type_: Option<BackendType>,
    /// Relative, not a percentage. Groups are sampled by weight before
    /// exclusions and selection run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub weight: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub models: Option<ModelSelector>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backends: Option<BackendSelector>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelSelector {
    /// Exactly one of `from_request` or `names` (admission-enforced).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_request: Option<bool>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub names: Vec<String>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BackendSelector {
    /// Semantic class, not a Kind name, so `Local` could later cover more than
    /// `InferenceWorkerSet`.
    #[serde(default, rename = "type", skip_serializing_if = "Option::is_none")]
    pub type_: Option<BackendType>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub names: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selector: Option<LabelSelector>,
}

/// Which class of destination a selector or tier admits.
///
/// A local candidate carries live per-endpoint telemetry; a provider candidate
/// carries only an empirical aggregate. Signals are scoped by this.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub enum BackendType {
    #[default]
    Local,
    Provider,
}

impl BackendType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Local => "Local",
            Self::Provider => "Provider",
        }
    }
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Exclusion {
    pub name: String,
    /// Optional request-scope guard, since first-match-wins rules can't compose
    /// exclusions. The router evaluates it for each candidate, with
    /// `inputTokens` as that candidate's own count. A candidate with no
    /// count, such as a provider, misses an `inputTokens` term.
    #[serde(default, rename = "if", skip_serializing_if = "Option::is_none")]
    pub if_: Option<RequestPredicate>,
    pub drop: CandidatePredicate,
}

/// Candidate-scope predicate. A predicate over a signal the candidate does not
/// carry does not match.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CandidatePredicate {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<RawPredicateValue>,
    /// Renamed explicitly: `rename_all` would give `predictedTtft`, and serde
    /// would silently ignore the schema's `predictedTTFT`. Pinned by
    /// `every_candidate_attr_name_round_trips_through_serde`.
    #[serde(
        default,
        rename = "predictedTTFT",
        skip_serializing_if = "Option::is_none"
    )]
    pub predicted_ttft: Option<RawPredicateValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix_cache_hit_ratio: Option<RawPredicateValue>,
    /// Mean queued prompts over the last 30s, so fractional: 5 prompts queued
    /// for two seconds reads about 0.3, and `greaterThan: 0` means any queueing
    /// in the window.
    ///
    /// Excluding every backed-up endpoint empties the candidate set, and
    /// `onEmpty` applies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queued_prompts: Option<RawPredicateValue>,
    /// Mean KV-cache utilization over the last 30s, 0.0..1.0.
    ///
    /// Unlike `queuedPrompts` it rises monotonically with pressure, so it is
    /// the one to threshold for "this GPU is nearly full".
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kv_cache_usage: Option<RawPredicateValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<CandidateModelPredicate>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend: Option<CandidateBackendPredicate>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CandidateModelPredicate {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<RawPredicateValue>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CandidateBackendPredicate {
    #[serde(default, rename = "type", skip_serializing_if = "Option::is_none")]
    pub type_: Option<RawPredicateValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<RawPredicateValue>,
    /// Local-only, so it never drops a provider candidate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ready_endpoints: Option<RawPredicateValue>,
    /// Provider-only. An aggregate, so it is a gate and never a ranking key.
    #[serde(
        default,
        rename = "observedTTFTP95",
        skip_serializing_if = "Option::is_none"
    )]
    pub observed_ttft_p95: Option<RawPredicateValue>,
    /// Provider-only, sourced from a `UsageBudget`, which does not exist yet.
    /// Parsed so using it produces a warning rather than being silently ignored.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget_exhausted: Option<RawPredicateValue>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SelectTier {
    /// Shorthand for `backends.type`; setting both is admission-rejected.
    #[serde(default, rename = "type", skip_serializing_if = "Option::is_none")]
    pub type_: Option<BackendType>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backends: Option<BackendSelector>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub minimize: Option<Minimize>,
    /// Destinations, in preference order. Exactly one of `minimize` or `order`
    /// (admission-enforced).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub order: Vec<String>,
}

impl ConsiderGroup {
    /// The group's backend-class constraint, from either spelling.
    pub fn backend_type(&self) -> Option<BackendType> {
        self.type_
            .or_else(|| self.backends.as_ref().and_then(|b| b.type_))
    }
}

impl SelectTier {
    /// The tier's backend-class constraint, from either spelling.
    pub fn backend_type(&self) -> Option<BackendType> {
        self.type_
            .or_else(|| self.backends.as_ref().and_then(|b| b.type_))
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub enum Minimize {
    /// A per-request prediction over prompt, prefix overlap and worker state.
    /// Local-only, so the CRD rejects it on a tier that could span both
    /// classes.
    #[default]
    PredictedTTFT,
    /// `PredictedTTFT` where available, `observedTTFTP95` otherwise. This ranks
    /// a per-request prediction against an empirical aggregate; use separate
    /// tiers to avoid mixing them.
    EstimatedTTFT,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub enum TieBreak {
    /// Prefer a local candidate over a provider one. Only matters within a
    /// tier spanning both classes, and only among ties.
    PreferLocal,
    #[default]
    Random,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
pub enum OnEmpty {
    /// Fail the request when every candidate has been excluded.
    #[default]
    Reject,
    /// Continue evaluating subsequent rules; if none yields a candidate, apply
    /// `spec.unmatched`.
    FallThrough,
}

#[cfg(test)]
mod tests;

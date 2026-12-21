---
status: superseded
superseded_by: design/2026-12-18-discovered-resources-only.md
date: 2026-12-14
author: Zahari Dichev
issue: 319
---

# Hold a provider's address, TLS settings and credentials on InferenceProvider

## Summary

`InferenceProvider` gains `baseURL`, `tls` and `auth`, and loses
`backendRef`. Kinference stops reading `GatewayBackend` objects and
stops writing `BackendBinding` objects, so an operator installs only
Kinference's CRDs. The design also removes what the binding left
behind: the Service watch, and the backend origin in the proto and in
the gateway crates.

The design goes past issue 319 in two places. The issue keeps
`backendRef` and does not mention the binding.

## Why

An operator who routes to a provider must install the Buoyant gateway's
CRD chart and create a `GatewayBackend` next to each
`InferenceProvider`.

The operator also gets no signal about a broken `GatewayBackend`. The
config stream drops a `GatewayBackend` that it can't convert, and the
provider's status still says `ResolvedRefs=True`. The operator learns
about a bad URL or a missing Secret from failed requests.

A contributor reads code for a gateway that no longer exists.
gatewayd takes pools and providers from the config stream and picks in
its own process. Nothing reads a `BackendBinding`, and nothing reads
the origin of a backend reference.

## Today

- `InferenceProviderSpec` holds `backendRef`, `api`, `path` and
  `models`, in `crates/kinference-policy/src/crd.rs`. The CRD schema
  requires `backendRef`.
- `resolve_provider` checks that `backendRef` is well-formed and that a
  `ReferenceGrant` permits a reference into another namespace, in
  `crates/kinference-policy/src/resolve.rs`. `resolve` never reads the
  `GatewayBackend`.
- The controller watches `GatewayBackend` objects and fills the
  `GatewayBackend` store. The controller watches the Secrets of the
  namespaces under `gateway.secret_namespaces` and fills the Secret
  store.
- `translate::dialable` in `kinference-configstream` validates a
  `GatewayBackendSpec` and converts it into the stream's `Dialable`.
  `insert_provider` sends nothing for an absent or invalid
  `GatewayBackend`. `insert_provider` sends the backend without a
  Secret that is absent, and gatewayd fails the dial until the Secret
  arrives.
- The key of a provider's backend on the stream is
  `{namespace}/{name}` of the `GatewayBackend`. `gateway-cp-client`
  splits the key at the first slash into an `ObjectKey`, and
  `gateway-runtime` joins the two parts again to find the backend.
- The status writer runs every 10 seconds, in
  `crates/kinference-controller/src/policy/status.rs`. It writes a
  status only for a provider that some `InferencePool` names:
  `Accepted=True` and `ResolvedRefs=True` for a provider that resolved,
  and `Accepted=False` for a provider that `resolve` rejected. The
  status writer reads neither store.
- The binding writer writes one `BackendBinding` for each
  `InferencePool`, unless `policy.backend_bindings` is false. The
  binding writer is the only reader of the Service watch, of
  `ServiceIndex`, and of `ResolvedWorkerSet::service_port`.
- Every `BackendRef` of a route has a `BackendOrigin` on the stream.
  The origin exists so that a data plane can see the object that a
  binding claimed. `translate` fills it with the pool,
  `gateway-cp-client` and `gateway-state` copy it, and
  `gateway-extension` offers it as `TargetBackend::origin`. No code
  calls `TargetBackend::origin`. A route names its pool in
  `inference_pool`.

## Proposal

### The fields

`baseURL`, `tls` and `auth` sit directly on the spec, with the names,
the sub-fields and the defaults that `GatewayBackendSpec` has today.

```yaml
apiVersion: kinference.buoyant.io/v1alpha1
kind: InferenceProvider
metadata: {name: openai, namespace: prod}
spec:
  api: OpenAI
  baseURL: https://api.openai.com/v1
  tls:
    ca: {name: corp-ca}
    sni: api.openai.com
    alpn: [h2, http/1.1]
  auth:
    type: ApiKey
    apiKey:
      secretRef: {name: openai, key: token}
  models:
    - name: gpt-4o
```

```rust
pub struct InferenceProviderSpec {
    #[serde(rename = "baseURL")]
    pub base_url: Option<String>,
    pub tls: Option<ProviderTls>,
    pub auth: Option<ProviderAuth>,
    pub api: Option<ApiFormat>,
    pub path: Option<String>,
    pub models: Vec<ProviderModel>,
}
```

- `ProviderTls`, `ProviderAuth`, `ProviderApiKey` and `ProviderOAuth2`
  are today's `GatewayBackendTls`, `GatewayBackendAuth`,
  `GatewayBackendApiKey` and `GatewayBackendOAuth2` under new names.
  Every field stays optional.
- The CRD schema requires `baseURL`, `api` and `models`. The printer
  column `Backend` shows `baseURL`.
- Each Secret reference names a Secret in the provider's namespace. A
  credential reference holds a name and a data key. A CA reference
  holds a name, and the CA is the Secret's `tls.crt`.
- No reference of a provider crosses a namespace. `resolve_provider`
  drops its `ReferenceGrant` check. The check for a pool's
  `destinations[].namespace` stays.

### Validation in `kinference-policy`

The checks of `translate::dialable` move into a new `backend` module of
`kinference-policy`. The module holds no proto type.

```rust
/// A provider's backend after validation. Holds Secret names and data
/// keys, never a value.
pub struct ProviderBackend {
    pub host: String,
    pub port: u16,
    pub path_prefix: String,
    pub tls: Option<BackendTls>,
    pub auth: Option<BackendAuth>,
}

pub fn validate(spec: &InferenceProviderSpec) -> Result<ProviderBackend, InvalidBackend>;

impl ProviderBackend {
    /// Each Secret that the backend names, with the data key that the
    /// backend reads from it.
    pub fn secret_refs(&self) -> impl Iterator<Item = SecretRef<'_>>;
}
```

`InvalidBackend` is today's enum from `translate::dialable`, with one
variant for each failing field.

`resolve_provider` calls `validate`. A provider without `baseURL` is
`Incomplete`. A provider whose fields fail gets `Accepted=False` with
the reason `InvalidBackend`, and the status message names the field.

```rust
pub struct ResolvedProvider {
    pub name: String,
    pub namespace: String,
    pub backend: ProviderBackend, // replaces backend_ref: ObjectKey
    // uid, labels, api, path and models as today
}

pub enum UnresolvedReason {
    // ...
    InvalidBackend(InvalidBackend),
}
```

`kinfctl check` reports the same rejections, because `kinfctl check`
runs `resolve`. `kinference-policy` gains a dependency on the `http`
crate, for the URL and the header name. The `http` crate holds types
only.

### The config stream

`translate` loses its `GatewayBackendIndex` argument. `insert_provider`
converts `ResolvedProvider::backend` into a `Dialable` and adds the
Secrets of `secret_refs` that the Secret store holds. The conversion
cannot fail, so every resolved provider travels.

- The key of a provider's backend is `provider/{namespace}/{name}`,
  from the provider's own namespace and name. The key of a worker set's
  backend is `workerset/{namespace}/{name}`.
- `gateway-cp-client` stops splitting the key. gatewayd's provider
  holds the key as one string, and `gateway-runtime` dials by it.
- Only the referenced keys of a Secret travel, and a CA travels as a
  certificate. A backend travels without a Secret that is absent.
- The publisher stops waiting for the `GatewayBackend` watch. It still
  runs `translate` again on each change of a watched Secret.

The proto loses the origin of a backend reference:

```proto
message BackendRef {
  string name   = 1;
  uint32 weight = 2;
}
// BackendOrigin is deleted.
```

### The status

`StatusHandles` gains the Secret store, and the status writer reads the
store on each run. For each provider, the status writer checks every
entry of `secret_refs` against the store. A credential is present when
the Secret holds the data key. A CA is present when `translate` would
send it. The status writer never copies a value.

- When the Secret store holds every reference, the status writer
  writes `ResolvedRefs=True`.
- When the Secret store lacks a reference, the status writer writes
  `ResolvedRefs=False` with the reason `InvalidRef`. The message names
  the field and the Secret. The message also says whether the Secret
  is absent, lacks the data key, or sits in a namespace that
  `gateway.secret_namespaces` does not list.
- The status writer writes `Accepted=True` next to either value of
  `ResolvedRefs`, and the provider stays in its pools.
- The status writer writes `ResolvedRefs=Unknown` while the Secret
  store has not listed, and when the `gateway` section is disabled.

A provider that no pool names still gets no status.

### What the design removes

| Where | What goes |
|---|---|
| `kinference-policy` | `backend_ref`, `BackendObjectRef`, the `GatewayBackend` and `BackendBinding` kinds with their sub-types, the `gateway_backends` and `services` modules, `PolicyIndex::services`, `ResolvedWorkerSet::service_port`, and the `GATEWAY_BACKEND_GROUP` and `GATEWAY_BACKEND_KIND` constants |
| `kinference-controller` | the `binding` and `gateway_backends` modules, the Service watch in `store`, the `policy.backend_bindings` setting, and the `gateway_backends` handle |
| `kinference-configstream` | `translate::dialable`, the `GatewayBackendIndex` argument, the publisher's wait on the `GatewayBackend` store, and the origin of each backend reference |
| Proto | `BackendRef.origin` and `BackendOrigin` |
| `gateway-config`, `gateway-state`, `gateway-cp-client`, `gateway-extension`, `gateway-runtime` | `BackendOrigin`, the `origin` field of each backend reference, `TargetBackend::origin`, and the `ObjectKey` of a provider's backend |
| `kinference` chart | the RBAC rules for `backendbindings` and `services`, the `gatewaybackend-reader` ClusterRole with its binding, and the `backend_bindings` value |
| CRD chart | `spec.backendRef` of `InferenceProvider` |
| Docs | the `BackendBinding` and `GatewayBackend` entries of ARCHITECTURE.md, the binding writer in docs/request-flow.md, and the mentions in docs/prior-art.md, docs/workflow.md, design/TEMPLATE.md, the pull request template and the review prompt |

The `BackendBinding` CRD and the `GatewayBackend` CRD stay with the
gateway's CRD chart. Kinference's charts hold no copy of either. The
designs that are already merged keep their text.

### Invariants

- `resolve` stays pure. `validate` reads the spec only.
- Secret bytes stay out of the snapshot. `ProviderBackend` holds
  Secret names and data keys. The admin API serves the snapshot, so
  the admin API now shows those names and keys.
- Only the leader writes, and after the removal the leader writes
  status only. The status writer reads one more store.
- The controller stays the one crate that talks to the API server. The
  change adds no watch and removes two.
- The import direction holds. `kinference-policy` still imports nothing
  of ours.
- `Watch` still sends nothing before the first publish. The first
  publish no longer waits for a `GatewayBackend` watch.

## Alternatives considered

Keep `backendRef` next to the new fields, as issue 319 asks. A provider
then has two sources for its backend. Kinference needs a rule for a
provider with both, a second backend key on the stream, and the
`GatewayBackend` watch. A provider with `backendRef` also keeps the
silent drop that the Why describes. Kinference has no release that
promises `backendRef` to an operator.

Nest the fields under `spec.backend`. Every provider manifest gains a
level, and the nesting groups nothing that the spec has a second use
for.

Add a backend kind to Kinference's own CRDs. Two providers can then
share one backend. The operator still writes two objects for each
provider, and the status still has to follow a reference.

Keep the binding writer. No gateway picks from a binding since the
removal of the `Picker` service, and a binding has no kind that could
name a provider with `baseURL`.

Keep `BackendOrigin` for a later extension. No code reads the origin,
and a route already names its pool in `inference_pool`.

Give each kind of missing reference its own reason. No project in Prior
art has a reason for a missing key or for a namespace that the
controller can't read. The message holds that detail.

Reject a provider whose Secret is missing. kgateway does so, the
Gateway API does so for a `BackendTLSPolicy` without any valid CA, and
Envoy AI Gateway leaves the backend out. The provider then leaves its
pools, and a policy that ranks the provider falls through to another
destination without a failed request. The issue asks for the opposite.
The provider travels, and requests succeed as soon as the Secret
exists.

## Prior art

All sources read on 2026-12-14.

Buoyant gateway. `GatewayBackend` holds `baseURL`, `tls` and `auth` in
one object, in `crates/gateway-cp/src/crd.rs`. The module doc says that
a route names the object where a Service would otherwise go. Kinference
sends no route that names a `GatewayBackend`, so that reason for a
separate object does not apply. For a missing Secret, `gateway-cp`
keeps `Accepted=True`, writes `ResolvedRefs=False` with the reason
`InvalidRef`, and still sends the backend, in
`crates/gateway-cp/src/status/build.rs`. Its message separates an
absent Secret from a missing key. The Proposal copies that behaviour.
`gateway-cp` watches every Secret in the cluster. Kinference can't,
because its chart grants one Role for each listed namespace.

Gateway API. GEP-4894, in `geps/gep-4894/index.md`, proposes a
`Backend` kind with inline TLS and forbids `BackendTLSPolicy` on it.
The GEP's reasons for inline are discoverability, simpler conflict
resolution and fewer CRDs. `BackendTLSPolicy` in GEP-1897 is a separate
object because Service is frozen. `InferenceProvider` has no such
constraint. `BackendTLSPolicy` uses one reason,
`InvalidCACertificateRef`, for a missing object and for a missing key,
in `apis/v1/backendtlspolicy_types.go`. GEP-4894 defines no credential
field.

agentgateway and kgateway. kgateway pull request 12830 moved the AI
provider into `AgentgatewayBackend`, which holds the address and inline
`policies.tls` and `policies.auth`, in
`controller/api/v1alpha1/agentgateway/agentgateway_backend_types.go`.
An `AgentgatewayPolicy` may set the same fields, and the backend's
value wins. Kinference has one source for each field and needs no
precedence rule. agentgateway also accepts an inline key value.
Kinference offers none.

Envoy AI Gateway. A provider takes three objects: `AIServiceBackend`,
an Envoy Gateway `Backend` and a `BackendSecurityPolicy`, in
`api/v1alpha1/`. One credential then serves many backends. Kinference
has no second consumer for a credential object, and the operator would
write three objects where the issue asks for one.

Envoy Gateway. `Backend` holds inline `tls`, in
`api/v1alpha1/backend_types.go`. A Secret outside the watched
namespaces reads as missing, in
`internal/provider/kubernetes/predicates.go`. Kinference's message
names the setting instead.

## Operator-visible changes

- `InferenceProvider` gains `spec.baseURL`, `spec.tls` and `spec.auth`,
  and loses `spec.backendRef`. The operator moves the three fields from
  each `GatewayBackend` to its provider.
- A provider can have `ResolvedRefs=False` with the reason
  `InvalidRef`, or `ResolvedRefs=Unknown`.
- A provider can have `Accepted=False` with the reason
  `InvalidBackend`. The pool's
  `status.unresolvedDestinations[].reason` shows the same reason.
- `kinfctl check` reports an invalid `baseURL`, `tls` or `auth`.
- The admin API's snapshot shows the Secret names and data keys of
  each provider.
- The operator lists the namespace of each provider under
  `gateway.secret_namespaces`.
- Kinference writes no `BackendBinding`, and watches no Service and no
  `GatewayBackend`. The `policy.backend_bindings` setting is gone, and
  so are the RBAC rules for `backendbindings`, `services` and
  `gatewaybackends` in the `kinference` chart.
- Proto: `BackendRef.origin` and `BackendOrigin` are gone.
- No metric changes.

## Compatibility and rollout

The change keeps no compatibility. A provider with `backendRef` and no
`baseURL` becomes `Incomplete`. Kinference and gatewayd ship in one
image, and the design does not support a gatewayd from before the
change. The operator rewrites each provider and upgrades the CRD chart
and the `kinference` chart in one release.
For a rollback, the operator installs the previous release of both
charts and restores the `GatewayBackend` objects.

The `BackendBinding` objects that exist stay until their pools go,
because each binding has its pool as owner. The operator can delete
them by the label `app.kubernetes.io/managed-by=kinference`.

## Break-down

- Remove the binding writer and the Service watch. Done: Kinference
  creates no `BackendBinding`, the `kinference` chart's RBAC grants no
  access to `backendbindings` or `services`, and the smoke test passes.
- Remove the origin of a backend reference from the stream. Done: the
  proto has no `BackendOrigin`, and the smoke test passes.
- Validate a backend in `kinference-policy`. `translate` calls the new
  module for a `GatewayBackend`. Done: a provider with a
  `GatewayBackend` still serves a request, and the smoke test passes.
- Replace `backendRef` with `baseURL`, `tls` and `auth`, and remove the
  `GatewayBackend` watch. The smoke test gains a provider whose
  `baseURL` is the dummy vLLM's Service. Done: on the kind cluster, a
  request for the provider's model succeeds, and the provider shows
  `ResolvedRefs=Unknown`. A provider with an invalid `baseURL` shows
  `Accepted=False`, and `kinfctl check` rejects it.
- Report a provider's Secret references in its status. Done: a provider
  whose Secret is missing shows `ResolvedRefs=False` and names the
  reference. After the operator creates the Secret, the status turns
  `True` and a request succeeds, with no change to the provider.

## Open questions

Should one unreadable namespace hold back every provider's status? The
Secret watch publishes no index until every listed namespace has
listed. A listed namespace without a Role therefore keeps
`ResolvedRefs=Unknown` on every provider.

Does the controller still need the `httproutes` rule? The chart says
that `InferencePool` status reads HTTPRoutes for `status.parents[]`.
Kinference sends every route itself, and the smoke test runs without
the Gateway API CRDs. The design leaves the rule alone.

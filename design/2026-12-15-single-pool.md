---
status: accepted
date: 2026-12-15
author: Zahari Dichev
issue: 351
---

# Serve one inference pool on a port from the chart

## Summary

One release serves one `InferencePool` on one cleartext HTTP port. The
chart always installs gatewayd and sets the port. Kinference accepts
the oldest pool in the release namespace and sends gatewayd one
listener and one route for that pool. `InferenceWorkerSet` and
`InferenceProvider` gain `allowedNamespaces`, and Kinference stops
reading `HTTPRoute` and `ReferenceGrant`. The operator then writes no
listener config, and needs no Gateway API CRD for a destination in
another namespace.

## Why

An operator who wants one inference endpoint describes it in three
places. The values hold a list of gateways with listeners, and
`gatewayd.clientId` has to name one entry of that list. The Kinference
kinds hold the pool, the policy and the destinations. A
`ReferenceGrant` holds the consent for a destination in another
namespace, and operators do run model servers in the namespaces of the
teams that own them.

A contributor reads an `HTTPRoute` watch that fills one status field.
No gateway reads that field since gatewayd picks in its own process.

## Today

- `GatewayConfig` holds `enabled`, `listen`, `secret_namespaces` and
  `gateways`, in `crates/kinference-configstream/src/config.rs`. A
  `ListenerEntry` holds `name`, `port`, `hostname`, `tls` and `pool`.
- `translate` returns one `Snapshot` for each gateway entry. The
  server keeps the snapshots in a map, parses `Hello.client_id` as
  `{namespace}/{name}`, and answers with the snapshot of that key.
- The route of a listener matches three exact paths, in `API_PATHS`:
  `/v1/chat/completions`, `/v1/messages` and
  `/v1/messages/count_tokens`. gatewayd answers 404 for every other
  path. The exact matches are the only guard. `api_call_of` in
  `gateway-runtime` reads every path that is not a messages path as a
  chat completion.
- The chart installs gatewayd only with `gatewayd.enabled`, and
  derives the ports of its Service from the entry that
  `gatewayd.clientId` names.
- A pool has `Accepted=True` when at least one destination resolved,
  and `Accepted=False` with the reason `NoDestinations` otherwise, in
  `crates/kinference-controller/src/policy/status.rs`. Kinference
  serves every pool that a listener names.
- `resolve` takes the `HTTPRoute` objects only to fill
  `status.parents` of a pool.
- `resolve` calls `grant_permits` for a destination in another
  namespace. Without a `ReferenceGrant` in the target namespace, the
  destination is unresolved with `CrossNamespaceNotGranted`. The
  controller treats both Gateway API watches as optional.
- Kinference watches every namespace, or the one namespace that
  `policy.namespace` names.

## Proposal

### The accepted pool

`resolve` takes the release namespace as an argument and chooses the
accepted pool. The accepted pool is the pool in the release namespace
with the oldest creation timestamp. Among pools with one timestamp, or
without a timestamp, the pool whose name sorts first wins.
`PolicyIndex` names the accepted pool.

```rust
pub fn resolve(
    pools: &[Arc<InferencePool>],
    policies: &[Arc<InferencePolicy>],
    worker_sets: &[Arc<InferenceWorkerSet>],
    providers: &[Arc<InferenceProvider>],
    release_namespace: Option<&str>, // replaces routes and grants
    pools_by_key: &PoolIndex,
    rejections: &RejectionIndex,
) -> PolicyIndex;

impl PolicyIndex {
    /// The pool that the release serves. `None` without a release
    /// namespace, and without a pool in it.
    pub fn accepted(&self) -> Option<&Arc<ResolvedPool>>;
}

pub struct ResolvedPool {
    /// How the pool fared against the other pools of the release
    /// namespace.
    pub acceptance: Acceptance,
    // namespace, name, policy and destinations as today; no parents
}

pub enum Acceptance {
    Accepted,
    /// Holds the name of the accepted pool.
    Conflicted(String),
    OutsideReleaseNamespace,
}
```

The status writer reports the choice on the existing `Accepted`
condition, and `status.state` shows the same reason:

| Pool in the release namespace | `Accepted` | Reason |
|---|---|---|
| accepted, with a resolved destination | `True` | `Accepted` |
| accepted, without a resolved destination | `False` | `NoDestinations` |
| not the oldest | `False` | `Conflicted` |

```yaml
# The second pool of the release namespace.
status:
  state: Conflicted
  conditions:
    - type: Accepted
      status: "False"
      reason: Conflicted
      message: the release serves pool `chat`, which is older
```

The message of `Conflicted` names the accepted pool. The status writer
writes no status to a pool outside the release namespace, because a
second release may own that pool.

Three consequences follow from the rule:

- When the operator deletes the accepted pool, the next oldest pool in
  the release namespace becomes the accepted pool on the next rebuild.
- When a tool deletes and re-creates the accepted pool, the pool gets
  a new timestamp and can lose to an older pool.
- `resolve` still resolves every pool. A worker set that only a
  `Conflicted` pool names keeps its discovery, its ingest and its
  status, and receives no request.

The release namespace is the pod's namespace, which
`leader::pod_namespace` already reads. `policy.pool_namespace`
overrides it for a process outside a cluster. The startup fails when
`policy.namespace` names a namespace other than the release namespace.
`kinfctl check` takes `--release-namespace`, and skips the rule
without it.

### The listener

The config gains a `data_plane` section with `inbound_port`, the port
that gatewayd binds for client requests. `GatewayConfig` keeps
`enabled`, `listen` and `secret_namespaces`, which configure the
config stream. `gateways`, `GatewayEntry`, `ListenerEntry` and
`ListenerTlsEntry` go away.

```rust
/// `data_plane`: what every gatewayd of the release serves.
pub struct DataPlaneConfig {
    /// The port that gatewayd binds for client requests.
    pub inbound_port: NonZeroU16,
}

pub struct GatewayConfig {
    pub enabled: bool,
    pub listen: SocketAddr,
    pub secret_namespaces: Vec<String>,
    // gateways is deleted
}

// Took &GatewayConfig, returned HashMap<GatewayId, Snapshot>, and
// failed on a gateway name.
pub fn translate(
    data_plane: &DataPlaneConfig,
    policy: &PolicyIndex,
    fleet: &Fleet,
    secrets: &SecretIndex,
) -> Snapshot;

impl Server {
    // Took &HashMap<GatewayId, Snapshot>.
    pub fn publish(&self, next: &Snapshot);
}
```

`translate` returns one `Snapshot`:

- one bind on `inbound_port`, with the HTTP protocol;
- one listener without a hostname and without TLS;
- for an accepted pool with a destination, one route with the three
  paths of `API_PATHS`, the pool, its worker sets, its workers and the
  backends of its providers.

Without an accepted pool, gatewayd holds the bind and the listener and
answers 404. The list of API calls does not change, so a request for
`/v1/models`, for embeddings or for any other path still gets 404.

The server keeps one snapshot and sends it to every gatewayd. The
server no longer parses `Hello.client_id`. The proto and gatewayd's
flags do not change, and the chart passes the name of the gatewayd
Deployment as `--client-id`.

`gateway.enabled` stays in the binary, so a Kinference with static
`workersets` and without `kubernetes.enabled` still starts.

### The chart

```yaml
# Before: the values of an install with one listener.
config:
  gateway:
    enabled: true
    gateways:
      - name: default/llm
        listeners:
          - {name: http, port: 8080, pool: default/chat}
gatewayd:
  enabled: true
  clientId: default/llm

# After. 8080 is the default, so the block is optional.
dataPlane:
  inboundPort: 8080
```

- The chart installs gatewayd's Deployment and Service in every
  release, and sets `gateway.enabled`.
- The `gatewayd` block of the values becomes `dataPlane`, with
  `adminPort`, `logLevel` and the other values as today.
- `dataPlane.inboundPort` sets the container port, the Service port
  and `data_plane.inbound_port` in the config. The default is 8080.
  gatewayd runs as a non-root user, so the port stays above 1023.
- A `gatewayd` block, `config.gateway.enabled`,
  `config.gateway.gateways` and `config.data_plane` fail the render
  with a message that names `dataPlane.inboundPort`.
- The RBAC rules for `httproutes` and `referencegrants` go away.

### Consent across namespaces

```yaml
apiVersion: kinference.buoyant.io/v1alpha1
kind: InferenceWorkerSet
metadata: {name: qwen, namespace: team-a}
spec:
  allowedNamespaces: [inference]
  serviceRef: {name: qwen, port: 8000}
```

```yaml
# The pool of the release in namespace `inference`.
apiVersion: kinference.buoyant.io/v1alpha1
kind: InferencePool
metadata: {name: chat, namespace: inference}
spec:
  destinations:
    - {kind: InferenceWorkerSet, name: qwen, namespace: team-a}
  policyRef: {name: chat-policy}
```

`InferenceWorkerSetSpec` and `InferenceProviderSpec` gain
`allowed_namespaces`, a list of namespace names. The list has no
wildcard and no selector. The pool's spec does not change.

```rust
pub struct InferenceWorkerSetSpec {
    /// The namespaces whose pool may name this worker set, besides the
    /// worker set's own namespace.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_namespaces: Vec<String>,
    // service_ref, profile and the other fields as today
}

pub struct InferenceProviderSpec {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub allowed_namespaces: Vec<String>,
    // base_url, tls, auth, api, path and models as today
}

pub struct InferencePoolStatus {
    pub state: Option<String>,
    pub destination_count: Option<i64>,
    pub conditions: Vec<Condition>,
    pub models: Vec<PoolModelStatus>,
    pub unresolved_destinations: Vec<UnresolvedDestination>,
    // parents is deleted
}
```

- A pool may use a destination in its own namespace, as today.
- A pool may use a destination in another namespace only when the
  destination lists the pool's namespace.
- A destination that a pool names without that consent is unresolved
  with `CrossNamespaceNotGranted`. A selector matches only the worker
  sets that consent.

`grant_permits`, the `ReferenceGrant` type and the grant watch go
away. Everyone who can write a worker set can open that worker set to
another namespace. An admin who needs to restrict that right uses an
admission policy on the field.

### What the design removes

| Where | What goes |
|---|---|
| `kinference-policy` | `HTTPRoute`, `ReferenceGrant`, `ParentRef` and `ParentStatus` with their sub-types, `InferencePoolStatus::parents`, `ResolvedPool::parents`, `grant_permits` |
| `kinference-controller` | the route watch and the grant watch in `store`, and the per-parent conditions in `status` |
| `kinference-configstream` | `GatewayEntry`, `ListenerEntry`, `ListenerTlsEntry`, `GatewayId`, `parse_gateway_id`, the certificate Secrets in `translate`, the map of snapshots in `server`, and every error of a gateway entry or a listener entry |
| `kinference` chart | the name of the `gatewayd` block, its `enabled` and `clientId`, the `kinference.gatewayd.ports` helper, and two RBAC rules |
| CRD chart | `status.parents` of `InferencePool` |
| Docs | the gateways list in README.md and docs/request-flow.md, and the sentences of ARCHITECTURE.md about one snapshot for each gateway |

The proto and the gateway crates keep binds, listeners with a hostname
or with TLS, and route matches. Kinference no longer sends a hostname
or TLS.

### Invariants

- `resolve` stays pure. The release namespace and the creation
  timestamps are inputs.
- The controller stays the one crate that depends on `kube`. The
  change removes two watches and adds none.
- Only the leader writes, and the leader still writes status and its
  Lease only.
- The server crate still reads the environment only at startup.
- `Watch` still sends nothing before the first publish.
- The import direction holds.

## Alternatives considered

Name the pool in the config. A delete or a re-create of the pool then
promotes no other pool, and the endpoint picker of the Gateway API
Inference Extension takes its pool from flags. The operator keeps a
value in step with an object, which is the mismatch between
`gatewayd.clientId` and a gateway entry in a new place.

Accept only a pool with a fixed name, through a CRD validation rule.
The API server then rejects a second pool in a namespace, and no pool
ever loses. Every pool of every release then has the same name. A
metric label or a log field with that name tells two releases apart
only by the namespace.

Reject every pool when two pools exist. The Gateway API rejects two
listeners that conflict. A second pool then takes down the endpoint of
the pool that works.

Put a finalizer on the accepted pool. The delete then waits until the
operator removes the finalizer, and Kinference becomes a writer of
pool metadata.

Declare the port on the pool. Kinference would then write gatewayd's
Service, or the operator would keep the pool and the chart in step.

Drop destinations in another namespace. The Gateway API Inference
Extension allows none. The field and the grant then both go away. An
operator whose teams run model servers in their own namespaces would
have to install one release for each team, or move the servers.

Keep `ReferenceGrant`. The consent then stays under its own RBAC rule.
The operator still installs a Gateway API CRD for one kind, and writes
a second object for each shared destination.

Add a grant kind to Kinference's CRDs. The grant kind keeps the RBAC
rule and the second object, and adds a fifth kind.

Pass an allowlist of paths through to a worker. llm-d-router passes
`/v1/models` and embeddings that way. A model list from one worker
leaves out the other worker sets and every provider. The design leaves
both calls to a later change.

## Prior art

All sources read on 2026-12-15.

Gateway API, conflicts. The API design guide, at
`gateway-api.sigs.k8s.io/guides/api-design`, gives a default rule for
a conflict: the oldest resource wins, a tie goes to the name, and
status shows the choice. Under GEP-713, a policy that loses a conflict
gets `Accepted=False` with the reason `Conflicted`. The Proposal
copies the rule and the reason. Neither document covers a delete of
the winner. A `GatewayClass` in use carries a finalizer, in
`apis/v1/gatewayclass_types.go`. Kinference writes no pool metadata,
so the Proposal has no finalizer.

Gateway API, consent. In `geps/gep-709/index.md`, GEP-709 chose
`ReferenceGrant` over config on the target, for three reasons. An
admin can restrict who writes a grant. One grant covers a namespace. A
field could not go onto every backend kind. The third reason does not
apply to kinds that Kinference owns. The first reason applies, and the
Proposal answers it with an admission policy. In
`geps/gep-724/index.md`, GEP-724 chose a field on the target for a
route that attaches to a listener. That field is `allowedRoutes`, and
its default is the listener's own namespace. `ReferenceGrant.from`
takes namespace names and no selector, because a selector invites an
insecure configuration. The Proposal follows `allowedRoutes` for the
place of the field and `ReferenceGrant.from` for its form.

Envoy Gateway and NGINX Gateway Fabric. In
`internal/provider/kubernetes/gatewayclass.go`, Envoy Gateway v0.2.0
accepted the oldest `GatewayClass` and promoted the next oldest on a
delete. In `internal/mode/static/state/graph/gateway.go`, NGINX
Gateway Fabric v1.6.2 served the oldest `Gateway` of its class and
gave the others `Accepted=False` with the reason `GatewayConflict`.
Both projects promote on a delete, and neither holds traffic. The
Proposal also promotes. NGINX Gateway Fabric names its one
`GatewayClass` in a flag, which is the first alternative above.

Gateway API Inference Extension. In `pkg/lwepp/server/options.go`, the
endpoint picker takes the name of its one `InferencePool` from flags,
and clears its state when that pool goes. In
`api/v1/inferencepool_types.go`, an `InferencePool` selects pods in
its own namespace only. Kinference already reaches a worker set in
another namespace, and the Proposal keeps that reach.

OpenShift and the Sail operator. Both accept one object of a kind
through a validation rule on `metadata.name`, in
`operator/v1/types_olm.go` and `api/v1/istiocni_types.go`. The second
alternative above describes that rule.

Istio and External Secrets. Istio's `exportTo` is a list of namespace
names on the object, and its default is every namespace. A
`ClusterSecretStore` lists namespace names and a selector in its
`conditions`. The Proposal uses a list of names with the opposite
default.

Envoy AI Gateway and llm-d-router. In `internal/extproc/server.go`,
Envoy AI Gateway registers one processor for each path and answers 404
for the rest. In `pkg/common/request/http_paths.go`, llm-d-router
forwards an allowlist of other paths to one pod and answers 403 for
the rest. Kinference already has the closed list with 404.

## Operator-visible changes

- Chart: `dataPlane.inboundPort` is new, with the default 8080. Every
  release runs gatewayd. The `gatewayd` block is now `dataPlane`, and
  it has no `enabled` and no `clientId`. A `gatewayd` block,
  `config.gateway.enabled` and `config.gateway.gateways` fail the
  render.
- Config: `data_plane.inbound_port` and `policy.pool_namespace` are
  new, and
  `gateway.gateways` is gone.
- `InferenceWorkerSet` and `InferenceProvider` gain
  `spec.allowedNamespaces`.
- `InferencePool` loses `status.parents`. `Accepted=False` has the new
  reason `Conflicted`. A pool outside the release namespace gets no
  status.
- gatewayd serves cleartext HTTP only. An operator who needs TLS for
  clients puts a mesh or an ingress in front.
- Kinference reads no `HTTPRoute` and no `ReferenceGrant`.
- `kinfctl check` takes `--release-namespace`.
- No proto change and no metric change.

## Compatibility and rollout

The change keeps no compatibility.

- A values file with `config.gateway.gateways` fails the render. The
  operator replaces the list with `dataPlane.inboundPort`.
- A release that served several pools serves one. The operator
  installs one release for each pool.
- A pool outside the release namespace stops serving. The operator
  moves the pool.
- A destination in another namespace stops resolving until the
  destination lists the pool's namespace. The operator adds
  `allowedNamespaces` before the upgrade of the `kinference` chart.
- A listener with TLS or with a hostname has no replacement.
- A release with `policy.namespace` set to another namespace fails
  the startup.

The operator upgrades the CRD chart first, then adds
`allowedNamespaces`, then upgrades the `kinference` chart. For a
rollback, the operator installs the previous `kinference` chart with
the previous values, and then the previous CRD chart. The rollback
assumes that the `ReferenceGrant` objects still exist. The upgrade
deletes none.

The end-to-end suite in the separate repository installs with
`config.gateway.gateways`, and needs new values with the third pull
request.

## Break-down

- Stop reading `HTTPRoute` and remove `status.parents` from the pool.
  Done: the `kinference` chart's RBAC grants no access to
  `httproutes`, a pool's status holds no `parents`, and the smoke test
  passes.
- Replace the `ReferenceGrant` check with `allowedNamespaces`. Done: a
  pool reaches a worker set in another namespace only when the worker
  set lists the pool's namespace, and `kinfctl check` reports the
  same. The chart's RBAC names no Gateway API resource, and the smoke
  test passes on a cluster without the Gateway API CRDs.
- Accept one pool and serve it on `dataPlane.inboundPort`. Done: on
  the kind cluster, an install with default values and one pool
  serves a chat completion. A second pool in the release namespace
  shows `Accepted=False` with the reason `Conflicted`, and becomes the
  accepted pool after the operator deletes the first. A values file
  with `config.gateway.gateways` fails the render.

## Open questions

Does an admission policy answer the RBAC reason of GEP-709? The
maintainers decide in the review of this design.

Does a release write status to a worker set or a provider outside the
release namespace? Two releases that watch every namespace both write
that status today. The maintainers decide in the review of this
design.

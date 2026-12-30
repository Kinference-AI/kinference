---
status: implemented
date: 2026-12-22
author: Zahari Dichev
issue: 373
---

# Group the crates by process, and build no kube in gatewayd

## Summary

`kinference-policy` splits in two. The policy engine and the resolved
types stay in `kinference-policy`, which loses `kube`, `k8s-openapi`
and `schemars`. The resource roots, `resolve`, `check` and the Secret
store move to a new crate, `kinference-resources`. Two small gateway
crates fold into their users, and two crates get a new prefix. A
`gateway-*` name then says that the crate runs in gatewayd only, and
no crate of gatewayd builds `kube`.

## Why

A contributor cannot rely on the `gateway` prefix. `kinference-router`
runs in gatewayd and has the other prefix. `gateway-cp-proto` and
`gateway-state` are linked into both processes.

ARCHITECTURE.md says that no gateway crate calls `kube`, and then
names an exception: `gateway-state` builds `kube` because the CRD
types derive from it. Nothing stops a data plane crate from naming an
`InferencePool` object, and the test support of the router already
builds such objects.

The control plane binary links `tokenizers` and `minijinja`, because
the policy API imports two items of the router.

The gain is in the layering, not in the build time. The image builds
every binary in one `cargo build`, so that build compiles `kube` once
either way.

## Today

- `kinference-policy` depends on `kube` with the `derive` feature, on
  `k8s-openapi` and on `schemars`. `cargo tree -p gatewayd -i kube`
  reaches gatewayd through `kinference-policy` only. 21 of the 342
  crates in gatewayd's tree exist for those three dependencies.
- `crd.rs` holds 48 types. Four specs derive `CustomResource`, and the
  derive generates the four resource roots. Every type derives
  `JsonSchema`. No code emits the schema, because the YAML in
  `charts/kinference-crds` is the source of truth.
- The data plane crates import the engine, the resolved types of
  `resolve.rs`, the policy store, and five spec types:
  `InferencePolicySpec`, `ModelAlias`, `ProviderModel`, `ApiFormat`
  and `BackendType`. `gateway-cp-client` deserializes an
  `InferencePolicySpec` from JSON on the config stream, so the serde
  form of that type is a wire contract.
- No data plane crate imports `check`, `secrets`, `backend`, `lint`,
  `rejection` or `warning`. Only the test support of
  `kinference-router` calls the `resolve` function.
- `kinference-configstream` depends on `gateway-state` for two key
  types, `InferencePoolKey` and `SecretKey`.
- `gateway-config` holds 665 lines. Its three users all depend on
  `gateway-state`. `gateway-drain` holds 231 lines, and
  `gateway-runtime` is its only user.
- The server crate imports `picker` and `first_served_upstream` from
  `kinference-router` for the policy API. `picker` imports only
  `kinference-fleet-state`.
- The chart sets the control plane's log filter to `kinference=info`.
  The filter matches a crate by the start of its name.

## Proposal

### The two policy crates

A type or a module stays in `kinference-policy` when a data plane
crate names it, or when a module that stays names it. Everything else
moves.

| `kinference-policy`, both processes | `kinference-resources`, control plane and `kinfctl` |
|---|---|
| the ids: `PoolKey`, `PoolId`, `PoolRef`, `ApiCall` | the four resource roots and their status types |
| `spec`: `InferencePolicySpec` with its children, `ModelAlias`, `ProviderModel`, `ApiFormat`, `BackendType` | the specs of `InferenceWorkerSet`, `InferenceProvider` and `InferencePool` |
| `predicate`, `compile`, `engine`, `explain` | the `resolve` function, `lint`, `rejection` |
| `resolved`: the output types of `resolve`, with `UnresolvedReason`, `Unresolved`, `DanglingPolicy`, `ProviderBackend`, `BackendTls`, `BackendAuth` and `InvalidBackend` | `backend::validate` |
| `store`, `provider_health`, `warning` | `check`, `secrets` |
| the key types `InferencePoolKey` and `SecretKey` | |

```toml
# crates/kinference-policy/Cargo.toml loses three lines.
kube = { workspace = true, features = ["derive"] }
k8s-openapi.workspace = true
schemars = "1"
```

`kinference-resources` depends on `kinference-policy`. The
controller, the config stream, the server crate and `kinfctl` depend
on `kinference-resources`. No crate of gatewayd names it, not even as
a dev-dependency.

`PolicyIndex` has private fields today, and `resolve` fills them. The
index gains a public constructor, so that `resolve` can build it from
another crate.

Three specs move with their roots and keep the derive. The derive no
longer asks for a schema, and no type derives `JsonSchema`:

```rust
// kinference-resources
#[derive(CustomResource, Clone, Debug, Default, Deserialize, Serialize)]
#[kube(
    group = "kinference.buoyant.io",
    version = "v1alpha1",
    kind = "InferencePool",
    namespaced,
    status = "InferencePoolStatus",
    schema = "disabled" // new
)]
pub struct InferencePoolSpec { /* as today */ }
```

`kinference-resources` still builds `schemars`, because the `derive`
feature of `kube` enables it.

The spec of `InferencePolicy` stays in `kinference-policy`, and the
derive cannot sit on a type of another crate. `kinference-resources`
defines that root by hand:

```rust
// kinference-resources
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct InferencePolicy {
    pub metadata: ObjectMeta,
    pub spec: kinference_policy::spec::InferencePolicySpec,
    #[serde(default)]
    pub status: Option<InferencePolicyStatus>,
}

impl kube::Resource for InferencePolicy {
    type DynamicType = ();
    type Scope = NamespaceResourceScope;
    // kind, group, version, plural, meta and meta_mut
}
```

The three public fields keep the struct literals of the tests. The
hand-written root serializes without `apiVersion` and `kind`. No code
serializes a root: the controller writes status as a merge patch, and
the admin API serializes specs. The JSON and the YAML of every spec
and of every status do not change. A test pins the JSON of
`InferencePolicySpec`.

The test support of the router stops calling `resolve`. It builds its
index from `ResolvedPool` values with `PolicyIndex::from_pools`.

### The folds

- `gateway-config` becomes the modules `secret` and `backend` of
  `gateway-state`.
- `gateway-drain` becomes the module `drain` of `gateway-runtime`.
  gatewayd already reaches it as `gateway_runtime::drain`.
- The config stream takes its two key types from `kinference-policy`
  and no longer depends on `gateway-state`.

### The names

The rule after the change: a `gateway-*` crate runs in gatewayd only.
A `kinference-*` crate runs in the control plane or in both processes,
and ARCHITECTURE.md says which.

| Today | After | Runs in |
|---|---|---|
| `kinference-router` | `gateway-router` | gatewayd |
| `gateway-cp-proto` | `kinference-configstream-proto` | both |

Two moves make the router a crate of gatewayd only. `picker` moves to
`kinference-fleet-state`, the one crate that `picker` imports.
`first_served_upstream` becomes a function of `kinference-policy`,
next to the type that it reads. The server crate then imports no
gateway crate, and the control plane binary links no `tokenizers` and
no `minijinja`.

The proto package stays `gateway.controlplane.v1`. The package is part
of the gRPC path, and a gatewayd of the previous version would fail
against a new control plane.

The control plane's log filter needs no change. The crate that leaves
the `kinference` prefix logs in gatewayd, whose filter is `info`.

The workspace then holds fourteen crates and the server crate. The
issue says thirteen, and does not count the new crate.

| Control plane | Both | gatewayd |
|---|---|---|
| `kinference-resources` | `kinference-policy` | `gateway-router` |
| `kinference-controller` | `kinference-fleet-state` | `gateway-state` |
| `kinference-fleet` | `kinference-configstream-proto` | `gateway-cp-client` |
| `kinference-configstream` | | `gateway-extension` |
| `kinference` | | `gateway-runtime`, `gatewayd` |

`kinfctl` is a tool and no process. It depends on
`kinference-resources` and `kinference-policy`.

### Invariants

- `kinference-policy` still imports nothing of ours, and has no
  client, no runtime and no Kubernetes type.
- `resolve` stays a pure function. It moves, and its inputs and its
  output do not change.
- The picker stays pure. It moves, and it still takes inputs that the
  router gathered.
- The controller stays the one crate that talks to the API server.
  ARCHITECTURE.md says today that the controller is the one crate that
  depends on `kube`. After the change, `kinference-resources` depends
  on `kube` too, for the types and the derive only.
- No gateway crate builds `kube`, and the exception for
  `gateway-state` leaves ARCHITECTURE.md.
- No Kinference crate depends on a gateway crate. Today the config
  stream depends on two and the server crate on one.
- Each move is one commit, and the tests pass after each commit.

Each pull request changes the sentences of ARCHITECTURE.md that it
makes false: the code map, the import direction, the line about
`kinfctl`, and the line about where a new CRD field goes.

## Alternatives considered

Gate the Kubernetes half behind a Cargo feature. The image builds
every binary in one `cargo build`, and Cargo then enables the feature
for all of them. gatewayd would link `kube` while
`cargo tree -p gatewayd -i kube` reports none.

Write every root by hand. The four roots then look alike, and
`kinference-resources` builds no `schemars`. The crate gains about
120 lines that the derive writes today.

Use `kube::core::Object` for the policy root. Its dynamic type fails
the bound of the controller's `ApiServer` trait, which asks for
`DynamicType = ()`.

Send a compiled policy on the stream. gatewayd then needs no spec
type. Every field of a policy then needs a proto message and a
translation. agentgateway works that way, with a controller in Go.

Give each crate a role prefix, such as `cp-`, `dp-` and `shared-`. A
name then also separates the control plane from both. The change
means fourteen renames in every manifest and every `use`. The renames
conflict with pull request #294, and they take the control plane's
crates out of the `kinference=info` filter.

Group the crates in directories by role. The folder name is then no
longer the crate name. The root manifest lists each path three times,
and the ai-review filters and the release workflow name crate paths.

Rename the proto package. No reader of the code gains from it, and the
rollout of one release would fail between the two Deployments.

Fold `gateway-extension` into `gateway-runtime`. Issue #198 and issue
#330 each add a stage to a request, and the trait is where a stage
plugs in.

## Prior art

All sources read on 2026-12-22.

Linkerd policy controller. `policy-controller/core` has no `kube`,
and holds plain types. `k8s/api` holds the `CustomResource` derives,
and `k8s/index` converts between the two. The gRPC server depends on
`core` only. The Proposal draws the same line. Linkerd keeps two
copies of some enums and converts between them. Kinference sends
`InferencePolicySpec` on the stream as JSON, so the Proposal shares
the types of the policy spec and converts nothing.

kube. The derive accepts `schema = "disabled"`, in
`kube-derive-5.2.0/src/lib.rs`. The derive has to sit on the spec's
definition. A struct with `metadata`, `spec` and `status` and a
hand-written `kube::Resource` impl works with `Api`, `watcher` and
`reflector`, per the bounds in `kube-runtime-5.2.0/src/watcher.rs`.

Cargo. The resolver page of the Cargo reference says that one command
that builds several packages unifies their features. That page is the
reason against the feature flag.

agentgateway and ztunnel. Both proxies receive protobuf and have no
`kube` in their lock file. Their controllers are written in Go and
translate every field.

rust-analyzer. The post "Large Rust Workspaces" argues for a flat
`crates/` directory in which the folder name is the crate name. Neon
and Deno group their crates in directories by role. Kinference has
fourteen crates, and the table in ARCHITECTURE.md gives the grouping
without a tree.

rust-lang/rust. Pull request 74862 moved every compiler crate in one
change, and the follow-up issue reports conflicts in most open pull
requests. The Break-down changes one crate for each pull request and
puts the rename of the router last.

## Operator-visible changes

One. A log line of the router has a target that starts with
`gateway_router`. The explicit target `kinference::observation`
stays. No config field, chart value, CRD field, proto message or
metric changes.

## Compatibility and rollout

A running deployment survives the upgrade. The JSON of a policy on the
stream and the gRPC path do not change, so either Deployment may roll
first. A rollback is the previous release.

Pull request #294 is a draft that touches `kinference-router`,
`picker.rs` and the policy API. The last two pull requests of the
Break-down conflict with it. Whichever side merges second rebases.

## Break-down

- Fold `gateway-config` into `gateway-state` and `gateway-drain` into
  `gateway-runtime`. Done: the workspace holds neither crate, and the
  smoke test passes.
- Move the key types of the config stream into `kinference-policy`.
  Done: `cargo tree -p kinference-configstream -e normal -i
  gateway-state` finds no path.
- Split `crd.rs`, `resolve.rs` and `backend.rs` inside
  `kinference-policy` into the modules that stay and the modules that
  move, and write the root of `InferencePolicy` by hand. Done: no
  module that stays names `kube`, `k8s-openapi` or `schemars`, and the
  smoke test passes.
- Move the Kubernetes modules into `kinference-resources`, and build
  the router's test index without `resolve`. Done:
  `cargo tree -p gatewayd -i kube` finds no path, and the same holds
  for `k8s-openapi` and `schemars`. The release workflow also starts
  for a change under `crates/kinference-resources`.
- Rename `gateway-cp-proto` to `kinference-configstream-proto`. Done:
  the ai-review filters name the new path, and the smoke test passes.
- Move `picker` to `kinference-fleet-state` and
  `first_served_upstream` to `kinference-policy`. Done:
  `cargo tree -p kinference -i tokenizers` finds no path.
- Rename `kinference-router` to `gateway-router`. Done: every crate
  that runs in gatewayd only has the `gateway` prefix, and
  ARCHITECTURE.md lists each crate under the control plane, gatewayd
  or both.

## Open questions

Does `picker` belong in `kinference-fleet-state`? The crate holds the
fleet's read side, and `picker` would be its first scoring code. The
maintainers decide in the review of this design.

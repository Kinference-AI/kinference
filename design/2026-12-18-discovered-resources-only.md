---
status: implemented
date: 2026-12-18
author: Zahari Dichev
issue: 362
---

# Send only discovered inference resources on the config stream

## Summary

The config stream sends only the resources that Kinference discovers at
runtime: the inference pool with its policy, worker sets, workers,
worker load, block batches, providers and Secrets. gatewayd takes its
listen address and its pick settings from flags that the chart passes.
The binds, listeners, routes, backends, filters and extension objects
leave the proto and the gateway crates. A contributor then maintains
one request path instead of a general proxy.

## Why

A contributor who changes the request path reads and tests a general
proxy. gatewayd matches hosts, paths, methods, headers and query
parameters, balances over endpoint sets, terminates TLS and runs
configured filters. Kinference uses none of that. Since the single-pool
design, every release sends the same shape: one bind, one listener and
one route for one pool.

An operator sets the pick settings in Kinference's config, and
Kinference forwards them to gatewayd. gatewayd reads five of the
settings once, when its router starts. A later change to one of the
five reaches gatewayd on the stream and has no effect until the
operator restarts gatewayd.

## Today

- `config_stream.proto` has eleven kinds in `Upsert`. Six of them hold
  no discovered state: `BindUpsert`, `ListenerUpsert`, `HttpRouteUpsert`,
  `BackendUpsert`, `ExtensionUpsert` and `PickSettingsUpsert`.
- `translate` in `kinference-configstream` builds one bind on
  `data_plane.inbound_port`, one listener named `http`, and one route
  with an exact match for each path of `API_PATHS`. The route lists one
  `EndpointSet` backend for each worker set and one `Dialable` backend
  for each provider. Kinference never sends an extension or a filter.
- A worker's address travels twice, in `WorkerUpsert.score_addr` and in
  the `EndpointSet` of the worker set's backend. `worker_target` in
  `gateway-runtime` looks the picked address up among the route's
  backends. gatewayd answers 500 when no backend lists the address.
- A provider pick names a backend key. `validate_target` finds the
  `Dialable` backend among the route's backend references and copies
  its path prefix, TLS settings and credential.
- `Config::pick_settings` in `src/config.rs` builds `PickSettings` from
  `tokenize`, `body_max_request_kb`, `body_max_total_kb`,
  `metrics.tenant_labels` and `observation_ttl_secs`. Kinference always
  sends `tenant_header` unset.
- gatewayd starts its router when the first `PickSettingsUpsert`
  arrives, in `gateway-runtime/src/pick.rs`. Before that, a request to
  an API path gets a 503. `fixed_at_start` names the five settings that
  the router reads only then: the tokenizer mount directory, the
  tokenizer warmup, the idle connections of the render pool, the tenant
  labels and the observation TTL. gatewayd logs a WARN line that asks
  for a restart when one of the five changes. gatewayd reads the two
  body limits for each request, so a change to a body limit applies
  without a restart.
- `gateway-state/src/store.rs` has 3,916 lines, about 2,330 of them
  tests. Most of the file resolves binds, listeners, routes, backends
  and extensions against each other.
- The P2C balancer in `gateway-runtime/src/lb` runs only for a route
  without a pool reference. No such route exists. A pick writes the
  in-flight count and the dial result of its target into the `lb`
  state, and nothing reads them.
- `gateway-extension-impls` holds the header modifiers and the
  redirect. Only an `ExtensionUpsert` can configure them.
- gatewayd's readiness turns true at the first `sync_complete` that
  gatewayd applies, and never turns false again.

## Proposal

### gatewayd flags

gatewayd takes these flags, and the chart passes each one:

| Flag | Replaces |
|---|---|
| `--listen-addr` | `BindUpsert`, `ListenerUpsert` |
| `--body-max-request-kb`, `--body-max-total-kb` | `body_max_*_bytes` |
| `--tokenizer-mount-dir`, `--tokenizer-warmup` | `tokenizer_*` |
| `--render-pool-max-idle-per-host` | the field of that name |
| `--tenant-labels` | `tenant_label_*` |
| `--observation-ttl-secs` | `observation_ttl_secs` |

`tenant_header` gets no flag, because no operator can set it today.

gatewayd binds `--listen-addr` and starts the router at startup, before
the stream connects. A router that fails to start ends the process.
Today gatewayd logs the failure and answers 503 until a restart.
Readiness keeps its meaning: the first applied `sync_complete`.

A change to a body limit now needs a gatewayd restart. The restart
drops the in-flight counts and the pending observations of that
gatewayd, and the stream sends the block index again.

### The request path

`gateway-runtime` runs one accept task on the listen address and serves
cleartext HTTP. The list of API paths moves from `translate` to
`gateway-runtime`. A request to an API path goes to the pick for the
pool that the store holds. A request to any other path gets a 404.
While the store holds no pool, a request to an API path gets a 503.

The pick returns a worker's `score_addr` or a provider. gatewayd dials
the `score_addr` over HTTP/1 without a lookup. For a provider, gatewayd
reads the dial settings from the provider that the pick returned. The
TLS client cache and the OAuth2 token cache use the provider's
namespace and name as their key. The store stamps a provider with a new
revision when the provider's dial settings or one of its Secrets
changes, and the TLS client cache reads that revision.

The pick stays an `Extension`. `gateway-runtime` builds the one
`PoolSelector` instance for each request, and the body gate in
`proxy/gate.rs` buffers the body for the instance as today. The trait
then has one implementation outside the tests. ARCHITECTURE.md allows a
trait only where two implementations exist. The design accepts the
exception, because issue 362 keeps the hooks. A refactor that folds the
pick into `proxy/http.rs` is outside this design.

### The proto

`Upsert` and `Remove` keep five kinds. The proto reserves nothing, and
the kinds that stay get new numbers. The last pull request of the
Break-down sets the final numbers.

```proto
message Upsert {
  oneof body {
    SecretUpsert        secret         = 1;
    InferencePoolUpsert inference_pool = 2;
    WorkerSetUpsert     worker_set     = 3;
    WorkerUpsert        worker         = 4;
    WorkerLoadUpsert    worker_load    = 5;
  }
}

message Remove {
  oneof key {
    SecretKey        secret         = 1;
    InferencePoolKey inference_pool = 2;
    WorkerSetKey     worker_set     = 3;
    WorkerKey        worker         = 4;
  }
}
```

A provider holds its own dial settings. `ProviderDial` has the fields
of today's `Dialable`, and `BackendTls` and `BackendAuth` keep their
fields:

```proto
message ProviderDestination {
  string namespace = 1;
  string name = 2;
  map<string, string> labels = 3;
  ProviderDial dial = 4;  // replaces BackendKey backend
  ApiFormat api = 5;
  optional string path = 6;
  repeated ProviderModel models = 7;
}

message ProviderDial {
  string host = 1;         // hostname or literal IP
  uint32 port = 2;
  string path_prefix = 3;  // "" = unset
  BackendTls  tls  = 4;    // unset dials in the clear
  BackendAuth auth = 5;    // unset sends no credential
}
```

`WorkerUpsert` doesn't change. Its `score_addr` is the address that
gatewayd dials. `SecretUpsert` stays, for a provider's CA and
credential.

These messages leave the file: `BindUpsert`, `ListenerUpsert`,
`ListenerTls`, `HttpRouteUpsert`, `HttpMatch` and its match messages,
`BackendRef`, `HttpFilter`, `ExtensionRef`, `BackendUpsert`,
`EndpointSet`, `Endpoint`, `Dialable`, `ExtensionUpsert`,
`ExtensionLimits`, `PickSettingsUpsert`, their keys and their enums.

### Crates

One type changes its crate: `FailureMode` moves from `gateway-config`
to `gateway-extension`. Every other type stays in its crate or leaves
the tree. The design folds no crate into another.

| Crate | Keeps | Loses |
|---|---|---|
| `gateway-cp-proto` | the messages above, the block and load messages | the messages that leave the file |
| `gateway-config` | `secret`: `Secret`, `TlsSecret`, `OpaqueSecret`, `SecretRef`. `backend`: `BackendTls`, `TrustRoots`, `AlpnProtocol`, `BackendAuth`, `ApiKeyAuth`, `OAuth2Auth`, `ClientAuthMethod` | the `bind`, `listener`, `route`, `filter` and `extension` modules. `Backend`, `StaticBackend`, `DialableBackend`, `Endpoint`, `BackendRef`, `BackendProtocol` |
| `gateway-state` | the Secret store. `fleet`: `FleetView`, `InferencePool`, `Destination`, `WorkerSet`, `Worker`. The dial material of `active.rs`: `ActiveBackendTls`, `ActiveTrustRoots`, `ActiveBackendAuth`, `ActiveApiKey`, `ActiveOAuth2`, `ClientSecret`. `SecretKey`, `InferencePoolKey` | `BindEvent`. `ActiveBind`, `ActiveListener`, `ActiveTls`, `ActiveHttpRoute`, `ActiveBackend`, `ActiveEndpointSet`, `ActiveDialable` and the reference types. The other keys. `PickSettings`, `TenantLabels` |
| `gateway-extension` | `Extension`, `Instance`, `Declarations`, `Cx`, `Selection`, `BodySource`, `LocalResponse`, `ResponseEnd`. Gains `FailureMode` | `Registry`, `ExtensionClass`, `ExtensionBuilder`, `Targets` |
| `gateway-extension-impls` | nothing: the crate leaves the workspace | the header modifiers and the redirect |
| `gateway-runtime` | `accept`, `gateway`, `pick`, `proxy/pick`, `proxy/gate`, `proxy/originate`, `proxy/oauth2`, `proxy/tap`, `proxy/access` | route resolution in `proxy/http`, TLS termination in `accept`, the `lb` module, `proxy/extensions` |
| `gateway-cp-client` | `fleet`, `blocks`, `load`, and the Secret conversion | the conversions of the six kinds |
| `gatewayd` | the binary, with the new flags | the call of `register_builtins` |
| `kinference-configstream` | `translate` for the pool, the worker sets, the workers, the providers and the Secrets | the `data_plane` config section. The bind, listener, route, backend, extension and pick settings of `Snapshot` |
| `kinference-policy` | `ResolvedProvider` | its `backend_key` field |
| `kinference`, the server crate | `observation_ttl_secs`, because the fleet reads it | `body_max_request_kb`, `body_max_total_kb`, and the top-level `metrics` and `tokenize` sections. A config file that still has one of them fails the startup |

`Target` in `gateway-extension` changes its shape. A `Target` is a
worker's address or a provider, and no longer names a backend of a
route.

After the change, `gateway-config` holds about a dozen types, and each
one describes a Secret or a provider's dial. A fold of the gateway
crates into the Kinference crates is outside this design. A fold moves
code without a change of behaviour or of the contract, and a separate
proposal covers it once the last pull request of this design merges.

### Invariants

- Import direction: unchanged. `kinference-configstream` still depends
  on `gateway-cp-proto` and `gateway-state`, and no gateway crate gains
  a dependency.
- `Watch` still sends nothing before the publisher's first publish.
- A `PoolId` still never travels on the stream.
- A block event and a load sample still take no lock of the store.
- The picker stays pure, and `resolve` stays a pure function. No crate
  gains a caller of the API server, and the change adds no writer.

ARCHITECTURE.md changes in the same pull requests: the opening
paragraph, the Provider entry of the vocabulary, the entry point of the
router, the section on `kinference-configstream`, the section on the
gateway data plane, and the Configuration paragraph.

## Alternatives considered

Remove the kinds from the proto only. gatewayd would build its one
bind, listener and route from its flags and keep the general model. The
contributor from the Why still maintains that model.

Keep the pick settings on the stream. A change to a body limit would
then keep applying without a gatewayd restart. `PickSettingsUpsert`
would stay for two fields. A change to Kinference's config already
restarts Kinference, and the restart ends every stream.

Send a provider as its own resource with a key. The pool's destinations
would name the key, and gatewayd would join the two. One release serves
one pool, and that pool's destinations already list each provider once.

Keep sending the six kinds for one transitional release. An old
gatewayd pod would keep its listener during the rollout. The removal
would span two releases, and an operator who skips the first release
gets no protection.

Give `Hello` a protocol version and refuse an older gatewayd. An old
gatewayd pod keeps its last state on a stream error, so the pod would
keep serving during the rollout. The check protects this one upgrade,
and the field and the check stay in the contract afterwards. The two
earlier designs for this stream keep no compatibility.

Read gatewayd's settings from a file. Pull request 361 removed
gatewayd's YAML config. Eight flags don't justify a second parser.

## Prior art

Sources read on 2026-12-18.

**Linkerd proxy**, `linkerd/linkerd2-proxy` at `92e629ef12` and
`linkerd/linkerd2-proxy-api` at `5fcf719e90`. `linkerd/app/src/env.rs`
reads every listen address and every limit from the environment.
`proto/inbound.proto` has no message that tells the proxy to bind an
address. Kinference adopts the split. Linkerd's upgrade guide,
<https://linkerd.io/2/tasks/upgrade/>, supports a skew of one major
version, and the controller keeps setting deprecated fields for older
proxies. That pattern needs a transitional release, which this design
rejects.

**Istio ztunnel**, `istio/ztunnel` at `1dea0f9df5`. `src/config.rs`
fixes the listen ports, and the stream has two types, for workloads and
for authorizations. <https://istio.io/latest/blog/2023/rust-based-ztunnel/>
says that Envoy-shaped config was "much larger and more expensive to
generate", and that purpose-built types push logic into the proxy.
gatewayd has the same fixed traffic shape. ztunnel discovers no
credentials, so it says nothing about a provider's dial settings.

**Envoy**, `envoyproxy/envoy` at `509d21a0e3`,
`docs/root/intro/arch_overview/operations/dynamic_configuration.rst`.
The docs describe a static listener with EDS on top as the first layer
of dynamic config. Envoy's `api/API_VERSIONING.md` never removes a
field within a major version. That rule suits many independent
clients. Kinference has one client, and that client ships in the same
image.

**llm-d router**, `llm-d/llm-d-router` at `f72fcd1dbf`,
`pkg/epp/server/options.go`. The endpoint picker takes its ports and
its body limits as flags and discovers the pool and the pods. The
picker is not a proxy, so it has no listener for client traffic.

**agentgateway**, `agentgateway/agentgateway` at `a2b0f71aad`,
`architecture/configuration.md`. A static tier, "set exactly once",
holds the ports and the logging settings. The control plane still
sends binds, listeners and routes, because one proxy serves many
Gateways. gatewayd inherited that model and serves one pool.

**NGINX Gateway Fabric**, `nginx/nginx-gateway-fabric` at `5f01e5389f`,
`docs/proposals/control-plane-config.md`. The proposal moves settings
from static config to a CRD, so that an operator changes them without
a restart. That reason applies to the two body limits. The design
accepts a restart for them.

**Protocol Buffers**, <https://protobuf.dev/best-practices/dos-donts/>.
The guide reserves the number and the name of a deleted field, so that
an old reader never misreads a new field. The design reserves nothing,
because no gatewayd of another version stays connected after the
upgrade. The guide also says that a reader can't tell an unset oneof
from a member that the reader doesn't know. gatewayd ends the session
on such an `Upsert` and reconnects.

**Consul**, `hashicorp/consul`,
`envoyextensions/xdscommon/envoy_versioning.go`. Consul reads the
proxy's version from the first request and refuses a proxy that is too
old. Alternatives considered rejects the same check on `Hello`.

## Operator-visible changes

- New values under `dataPlane`, with today's defaults:
  `bodyMaxRequestKb` 8192, `bodyMaxTotalKb` 262144, `tenantLabels`
  `all`, `tokenizerWarmup` true, and `renderPoolMaxIdlePerHost` unset.
  The chart renders them as gatewayd flags.
- The chart derives `--listen-addr` from `dataPlane.inboundPort` and
  `--tokenizer-mount-dir` from the `tokenizers` values.
- Removed from `config`: `body_max_request_kb`, `body_max_total_kb`,
  `metrics` and `tokenize`. A values file that sets one of them fails
  the render. The message names the new value, or the `tokenizers`
  values for `tokenize.local.mount_dir`.
- `config.observation_ttl_secs` stays. The chart passes the same value
  to gatewayd as `--observation-ttl-secs`.
- A change to one of these values rolls the gatewayd pods. Today the
  change rolls Kinference.
- A request to an API path gets a 503 while gatewayd holds no pool.
  Today the request gets a 404.
- gatewayd exits when its router can't start.
- The proto loses the messages that the Proposal lists.

## Compatibility and rollout

The change keeps no compatibility. Both binaries ship in one image, and
one chart installs both.

The operator edits the values file and runs one `helm upgrade`. Helm
can't order the two Deployments. An old gatewayd pod that reconnects to
a new Kinference knows none of the new numbers in `Upsert`. The old pod
ends each session at the first `Upsert`, before any purge, and keeps
its listener and its last state. The old pod then picks from workers
and load that no longer change, until the new gatewayd pod replaces
it. The chart runs one gatewayd replica and recreates the Kinference
pod, so every upgrade across this change has that window.

A new gatewayd pod that connects to an old Kinference ends the session
at the first kind that the pod doesn't know, and stays unready until
the new Kinference serves.

For a rollback, the operator installs the previous chart with the
previous values. A new gatewayd pod that reconnects to the old
Kinference keeps its last state and its listener until the rollback
replaces the pod. Neither process keeps state across a restart.

The end-to-end suite in the separate repository needs the new values
with the first pull request.

## Break-down

- Take the pick settings from gatewayd's flags. Done: the chart passes
  the flags from the `dataPlane` values, and a values file with a
  removed `config` field fails the render. gatewayd starts its router
  before the stream connects. The proto has no pick settings message.
- Dial a worker at its `score_addr` and a provider from its own dial
  settings. Done: a request reaches a worker and a provider as before.
  The proto has no backend message and no `BackendRef`, and
  `gateway-runtime` has no `lb` module.
- Listen on `--listen-addr` and serve the pool on the API paths. Done:
  a request to an API path reaches the pool, a request to any other
  path gets a 404, and the smoke test expects a 503 before the pool
  arrives. The proto has no bind, listener, route or filter message,
  and `gateway-state` has no bind, listener, route or backend type.
- Remove the extension objects, the class registry and the built-in
  filters. Done: the proto has no extension message, the workspace has
  no `gateway-extension-impls` crate, and the smoke test passes.

## Open questions

Which status does gatewayd answer on an API path while it holds no
pool? The design proposes 503, and today's answer is 404. The
maintainers decide in the review of this design.

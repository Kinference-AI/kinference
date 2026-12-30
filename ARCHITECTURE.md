# Architecture

Kinference picks the endpoint that serves an LLM request fastest. Two
processes do the work. gatewayd is the proxy, and it picks in its own
process. gatewayd buffers the request body, tokenizes the prompt, matches
the prompt's prefix against the blocks that each worker has cached, reads
each worker's load, predicts a wait time for each worker, and dials the
winner. The `InferencePolicy` of the `InferencePool` first narrows
and ranks the candidates, and the winner may be a provider outside the
cluster. gatewayd reads the first token and the usage from the response.
That report closes the pick's in-flight state and leaves a row that
operators use to tune the predictor.

Kinference is gatewayd's control plane, and it serves no request.
Kinference discovers the workers, ingests their KV events, scrapes their
metrics, and sends the pools, the workers, the cached blocks and the load
to gatewayd on the config stream. Kinference also watches the custom
resources, turns worker sets into pools and writes their status. The
replicas elect one of themselves to do the writing.

This page is the map: where code lives, which way imports go, what must
stay true, and where new code goes. Change it in the same pull request as
any move. To follow one request step by step, read
[docs/request-flow.md](docs/request-flow.md).

## Vocabulary

- Worker: one vLLM engine process. It serves `/metrics` and `/v1/models`
  over HTTP and publishes KV-cache events over ZMQ.
- Worker set: a group of workers with one profile. An
  `InferenceWorkerSet` or the config declares a worker set, and both
  resolve to a `WorkerSetSpec`. A `WorkerSetSpec` holds the `PoolSpec`
  that builds the pool, and the discovery config. The workers of one
  worker set may have different block sizes.
- Pool: the runtime state of exactly one worker set: its radix tree, its
  worker registry, its in-flight bookkeeping and the lock that serializes
  commits. Kinference never merges pools, but one pick may score several.
- Profile: the tuning that a pool uses: predictor coefficients, picker
  policy and the tokenize mode. The config names each profile, and worker
  sets reference a profile by that name.
- Block: a fixed run of tokens, as long as the worker's block size.
  Ingest learns each worker's block size from the worker's KV events.
  Engines publish cache events per block, so the block is the unit of
  prefix matching.
- Index: the radix tree of blocks that each worker has cached. Kinference
  builds it from the KV events, one index per pool.
- Pick: one routing decision, which gatewayd's router makes. The body
  goes in; an endpoint and a request id come out.
- In-flight: picks that a gatewayd has dispatched but not yet observed,
  and dispatched prefixes that are not yet in the index. Both credit a
  worker before the engine reports. Each gatewayd counts only its own.
- Observation: what a pick leaves behind until gatewayd reports.
  Finishing an observation releases the in-flight state and logs an event
  of predicted versus observed latency.
- `InferencePool`: the resource that names the destinations that a request
  may reach, and the policy that chooses among them. Not a pool.
- Provider: a destination outside the cluster, which an
  `InferenceProvider` declares with its URL, TLS settings and credential
  reference. gatewayd dials it. gatewayd's router
  learns the provider's health from the responses that gatewayd sees, and
  Kinference does not know the health.
- Snapshot: the resolved view of pools, worker sets, providers and
  compiled policies. The controller publishes it; the config stream and
  the admin API read it. gatewayd builds its own from the stream.
- Leader: the one replica that writes status.

## Entry points

- `server::run`, in `src/server.rs`. The binary. It loads the config,
  makes the one metrics registry, builds the fleet, starts the fleet,
  starts the control plane, spawns the admin listener and, when the
  `gateway` section is enabled, the config stream. It waits until a signal
  arrives. Then it cancels and waits for the config stream and the
  control plane.
- `Fleet::new` and `Fleet::start`, and `controller::start`. The two
  subsystems of the server. The server builds each one once, from its
  settings and a struct of shared handles.
- `KinferenceService::start`. The router. `gateway-runtime` builds it once
  in gatewayd's process at startup, from the settings in gatewayd's flags.
- `KinferenceService::pick`, `first_token`, `final_token` and `abort`, in
  the router's `service::calls`. The calls of one request, which
  `gateway-runtime` makes. `lifecycle::pick_and_record` is the pick itself,
  in five typed steps.
- `crates/kinfctl/src/main.rs`, the CLI. It reads manifests and runs the
  checks of `kinference-resources` without a cluster.
- `config_stream.proto`, in
  `crates/kinference-configstream-proto/proto/gateway/controlplane/v1`,
  the wire contract between Kinference and gatewayd.

## Code map

Each concern has one crate. Each crate's `lib.rs` lists its modules and
what they own; this map stays at the crate level.

A crate's prefix says where the crate runs. A `gateway-*` crate runs in
gatewayd only. A `kinference-*` crate runs in the control plane or in both
processes, and the table says which.

| Control plane | Both | gatewayd |
|---|---|---|
| `kinference-resources` | `kinference-policy` | `gateway-router` |
| `kinference-controller` | `kinference-fleet-state` | `gateway-state` |
| `kinference-fleet` | `kinference-configstream-proto` | `gateway-cp-client` |
| `kinference-configstream` | | `gateway-extension` |
| `kinference` | | `gateway-runtime`, `gatewayd` |

`kinfctl` is a tool and runs in neither process.

### `kinference-policy`, in `crates/kinference-policy`

The part of routing policy that both processes use: the ids, the keys of
an `InferencePool` and of a Secret, the spec of an `InferencePolicy` with
the spec types that the data plane reads, the predicate grammar, the
compile step that runs once per `InferencePolicy` revision, candidate
generation and selection, the explain trace, the types of the resolved
snapshot and the warnings. The crate also holds the snapshot store that
the controller fills and the router reads.

**Invariant.** No client, no runtime, no I/O, and no Kubernetes type. The
crate depends on neither `kube` nor `k8s-openapi`.

### `kinference-resources`, in `crates/kinference-resources`

The resource types of the four CRDs, and everything that reads a resource
object without a cluster: the resolution of the resources into the
snapshot, the lint, the manifest checks behind `kinfctl check` and the
checks of a provider's URL, TLS settings and credential settings.
`resolve` also chooses the pool that the release serves: the oldest pool
of the release namespace, which the controller passes in. The crate also
holds the Secret store that the controller fills and the config stream
reads. The status writer reads the Secret store too, to check each
Secret reference of a provider. Secret bytes stay out of the snapshot,
because the admin API serves the snapshot.

**Invariants.** No client, no runtime, no I/O. The crate depends on `kube`
for the resource types and the derive only. `resolve` is a pure function
over the CRD contents, so the controller's watcher and `kinfctl` reach the
same answer from the same inputs. No crate of gatewayd depends on this
crate.

### `kinference-fleet-state`, in `crates/kinference-fleet-state`

The read side of the fleet: the state that a pick reads and commits into.
Pools and the pool registry, the worker registry, the model index, the
store of load samples, the in-flight trackers, the profile types, the
fleet's gauges, and the helpers that register a metric family. The crate
also holds the picker, which predicts each worker's wait and ranks the
workers. Each pool
also owns a block feed, which numbers every block event in its worker's
sequence and offers the event to the fleet's block sinks. The store of
load samples offers each sample that the scrape records to its load
sinks.

**Invariants.** The crate spawns no task, and depends on neither `zmq` nor
an HTTP client. The picker is pure: it takes inputs that the router has
already fetched and returns a ranking. Fleet-wide state uses the worker id as its key, and the
first pool that registers a worker owns it. Pools are independent and
share no radix trees. In Kinference, a pool's block feed is the only
writer of the pool's index. A block sink must not block, because it runs
on the ingest task. A load sink must not block, because it runs on the
scrape task.

### `kinference-fleet`, in `crates/kinference-fleet`

The write side of the fleet: which workers exist, and what the engines
report. The pool manager, the coordinator that takes discovery and
eviction events, the scrape of engine metrics and the ZMQ ingest of KV
events. Each of the four writes into the types of `kinference-fleet-state`.

**Invariant.** The fleet never holds a Kubernetes client: the server
supplies discovery as a task, through a factory.

### `gateway-router`, in `crates/gateway-router`

The request path, which gatewayd runs in its own process. The calls of one
request, the tokenizer, scoring, the policy driver, the pick lifecycle and
the observations that a pick leaves behind. The pick calls the picker of
`kinference-fleet-state`.

**Invariants.** Only `commit` writes state, and only under the pool's pick
lock. Policy ranking holds no pool lock. The crate
does not depend on `tonic`.

### `kinference-controller`, in `crates/kinference-controller`

The Kubernetes control plane. The CRD watch that feeds the snapshot, the
worker-set reconcile that turns `InferenceWorkerSet`s into pools, the
status writer, leader election over a Lease, and the
EndpointSlice discovery that the fleet runs. When the `gateway` section
is enabled, the controller also watches the Secrets in the namespaces
under `secret_namespaces`, and fills the Secret store. The status writer
then reports in a provider's status whether the Secret store holds each
Secret that the provider names.

**Invariants.** It is the one crate that holds a `kube` client.
`kinference-resources` also depends on `kube`, for the types and the
derive only. Everything that talks to the API server goes through
`api::ApiServer`, which has a live implementation and a recorded one for
tests. Only the leader writes.

### `kinference-configstream-proto`, in `crates/kinference-configstream-proto`

The wire contract of the config stream: `config_stream.proto` and the
types that `tonic` generates from it. Both processes link the crate.
`kinference-configstream` uses the server half, and `gateway-cp-client`
uses the client half.

**Invariant.** The crate imports nothing of ours. The proto package stays
`gateway.controlplane.v1`, because the package is part of the gRPC path.

### `kinference-configstream`, in `crates/kinference-configstream`

The config stream that gatewayd takes its config from. The snapshot that
every gatewayd of the release receives, the difference between two
snapshots, the server of `ConfigStream.Watch`, and the `gateway` section
of the config. `translate` turns the policy snapshot, the fleet's worker
sets with their workers and the watched Secrets into one snapshot. The
snapshot holds the fleet state of the pool that the release accepted: the
inference pool, its worker sets, the workers of those worker sets and the
Secrets that its providers name. Each provider
destination of the inference pool holds the provider's dial settings.
The server sends the one snapshot to every gatewayd, and the `client_id`
of a gatewayd only names it in the log. The publisher runs `translate`
again on each change of the policy snapshot, of the set of worker sets, of
a worker or of a watched Secret.

Each open stream also sends the cached blocks of the workers that it has
sent. The stream registers one block sink, sends a worker's blocks as one
dump, and then sends the worker's events in batches. A worker whose events
overflow the stream's queue gets a new dump on the open stream.

Each open stream also sends the load of the workers that it has sent. The
stream registers one load sink, keeps the latest sample of each worker,
and sends the changed samples in one update, at most once a second. The
publisher and the snapshot hold no load.

**Invariants.** Only the server crate imports this crate. `tonic` stays in
the `server` module. `Watch` sends nothing before the publisher's first
publish, which waits until the policy snapshot, the Secret watches and the
discovery of the accepted pool have listed.

### `kinference`, the server crate at the top of `src`

The operator surface: the config and its validation, the wiring in
`server`, the admin listener with `/readyz`, `/metrics`, the fleet view at
`/api/fleet` and the read-only policy API, the Prometheus exposition and
the version string. `admin::fleet_api` documents the shape of the fleet
view.

**Invariant.** It is the only crate that reads the environment, and it
reads the environment only at startup. Among the Kinference crates, it is
also the only one that uses `anyhow`.

### `kinfctl`, in `crates/kinfctl`

The CLI. It imports `kinference-resources` and `kinference-policy`, and
nothing else of ours.

### The gateway data plane, in `crates/gateway-*` and `crates/gatewayd`

The proxy that sits in front of the workers: `gatewayd` is its binary,
`gateway-runtime` serves the traffic and coordinates shutdown,
`gateway-state` holds the secrets and the providers with their types,
`gateway-extension` holds the extension types, of which the pick
is the one instance that a request runs, and
`gateway-cp-client` receives the config stream. `gateway-router` runs
the pick, and has its own section above.

`gateway-state` also holds the fleet state that the config stream sends:
inference pools, worker sets and workers. The
store keeps that state in the types of `kinference-fleet-state` and
`kinference-policy`, and `gateway-cp-client` converts the stream's
messages into those types. The store also resolves the dial settings of
each pool's providers against its Secrets. A provider gets a new revision
only when its resolved dial settings change. `gateway-cp-client` also applies the stream's
block batches to the indexes of the store's pools, and writes the stream's
worker load into the fleet's store of load samples. `gateway-cp-client`
stamps each sample with its arrival time minus the age that the stream
names.

`gatewayd` binds `--listen-addr` at startup, before the config stream
connects, and `gateway-runtime` accepts on that one listener until the
drain fires. A bind that fails ends the process.
`gateway-runtime` starts the router of `gateway-router` in gatewayd's
process at startup, also before the config stream connects. The router gets
the pick settings from gatewayd's flags, and the store's fleet handles
and policy store. `gateway-runtime` holds the router, and with it
the pending observations, the health of each provider and the tokenizers.
`gateway-runtime` serves the store's pool on `/v1/chat/completions`,
`/v1/messages` and `/v1/messages/count_tokens`. For each request to one
of these paths, it asks that router for the destination, and reports the
first token, the usage or the abort to it. It answers `GET /v1/models`
from the fleet state in the store, without a pick: the model names that
ready workers serve and the aliases that worker sets declare, so a
client finds its models at the same base URL as its completions. A
request to any other path gets a 404, and a request to one of these
paths gets a 503 while the store holds no pool. `gateway-runtime` dials
a picked worker at the worker's `score_addr`. It dials a picked
provider from the dial settings that the store holds for the provider,
and keeps the provider's TLS client until the provider's revision
changes.
`gatewayd` creates the one `prometheus` registry that
`kinference-fleet-state` and the router record into in its process, and
serves the fleet's gauges and the router's families on its `/metrics`.

**Invariants.** No Kinference crate depends on a gateway crate. The one
exception is the tests of `kinference-configstream`, which use
`gateway-cp-client` and `gateway-state`. `gateway-cp-client` depends on
`kinference-configstream-proto`.
`gateway-state`, `gateway-cp-client`, `gateway-router` and `gatewayd`
depend on `kinference-fleet-state`, and the first three also on
`kinference-policy`.
`gateway-runtime` depends on `kinference-policy` and is the only
crate that depends on `gateway-router`. The tests of `gateway-runtime`
and of `gateway-router` also use the fixtures of
`kinference-fleet-state`. No gateway crate depends on the
fleet, the controller, `kinference-configstream` or `kinference-resources`. No
gateway crate builds `kube`. A `PoolId` never travels on the stream: each
process mints its own, and the stream names a worker set by its `PoolKey`. A block event takes no lock of
the store: `gateway-cp-client` finds a worker's pool once, at the end of
the worker's dump, and then writes the pool's index. A load sample takes
no lock of the store either: `gateway-cp-client` checks the worker against
the pool registry and writes the store of load samples.

### Import direction

- `kinference-policy` imports nothing of ours.
- `kinference-resources` imports `kinference-policy`.
- `kinference-fleet-state` imports `kinference-policy`.
- The fleet imports `kinference-fleet-state` and `kinference-policy`.
- The router imports `kinference-fleet-state` and `kinference-policy`,
  never the fleet.
- The controller imports the fleet, `kinference-fleet-state`,
  `kinference-resources` and `kinference-policy`, never the router.
- The config stream imports the fleet, `kinference-fleet-state`,
  `kinference-resources`, `kinference-policy` and
  `kinference-configstream-proto`.
- `gateway-state` and `gateway-cp-client` import `kinference-fleet-state`
  and `kinference-policy`. `gateway-cp-client` also imports
  `kinference-configstream-proto`. `gatewayd` imports
  `kinference-fleet-state`.
  `gateway-runtime` imports the router and `kinference-policy`.
- The server crate imports the controller, the config stream, the fleet,
  `kinference-fleet-state`, `kinference-resources` and `kinference-policy`,
  never the router.

`kube`, `reqwest`, `tonic`, `axum` and `zmq` stay at the edges. Decision
logic takes data and returns data.

## Cross-cutting concerns

### Configuration

The server crate's `config` module loads one `Config` at startup and
validates it. Each subsystem declares its settings as a struct next to the
code that reads them; `config` assembles and checks them. Nothing reads an
environment variable after startup. gatewayd has no config file. It takes
its listen address and the settings of the pick from its flags, which the
chart passes.

### Errors

Each library crate has its own hand-written `Error` enum. Only the binary
uses `anyhow`, to add context before it exits.

### Metrics

The server creates the one Prometheus registry and lends it to each crate.
`gatewayd` does the same for `kinference-fleet-state` and the router in
its process.
Each crate has a metrics struct that registers the crate's families through
the helpers in `fleet_state::metrics`, and the crate records each metric
where the event happens. Metric names start with `kinference_`. The admin
listener renders the registry; it owns no family of its own beyond
`build_info`.

### Locking

Kinference uses standard mutexes and takes them through the helpers in
`fleet_state::sync` and `controller::sync`, which recover from poisoning.
Every guarded map changes only by single inserts and removes or by a swap
of the whole value, so a panic elsewhere cannot leave a map torn. Stale but
whole data is better than a panic that spreads. The pool's pick lock is the
one critical section on the request path.

### Shutdown and leadership

`server` creates one `CancellationToken` and clones it into every task.
On SIGTERM or SIGINT, `server` cancels the token, which ends every config
stream and the stream's publisher, and gives the control plane a bounded
moment to vacate its Lease, so that the peer takes over at once.
Leadership gates only the status writer; routing never waits on it.

### Observability

Kinference writes structured logs through `tracing`, and `RUST_LOG`
filters them. `KINFERENCE_LOG_FORMAT=json` switches the logs from text to
JSON. Metrics work as described above. For each streaming pick, the
router logs a debug event under the `kinference::observation` target, with
the predicted and the observed times. Operators use these events to refit
the predictor.

### Testing

Unit tests sit next to their module, in a sibling `tests.rs`. The
controller tests run against `api::Recorded`, which answers from objects
that the test supplies, so no test needs a cluster. The router's tokenizer
and service have `test_support` modules for the same reason.
`tests/fake_vllm.py` publishes KV events for local runs, and
`tests/e2e/smoke.sh` runs the real engine with dummy weights on a kind
cluster, and sends one request through gatewayd to a worker and one to a
provider.

## Where new code goes

- A new signal for scoring. Collect it in the fleet, in `scrape` or
  `ingest`. Store it in `kinference-fleet-state`, in the worker registry or
  in `samples`. Read it in the router's scoring. The picker stays pure.
- A new message or field of the config stream. Add it to
  `config_stream.proto`. `kinference-configstream` fills it, and
  `gateway-cp-client` converts it into the types of the store.
- A new metric. Add it to the metrics struct of the crate where the event
  happens, through the helpers in `fleet_state::metrics`. Record it there.
- A new config setting. Add it to the config struct of the subsystem that
  reads it, next to that code. Validate it in `config`. Give it a type, not
  a raw string.
- A new CRD field or policy rule. Put a field of the `InferencePolicy`
  spec and the pure policy logic in `kinference-policy`. Put any other
  resource type, and the code that reads a resource object, in
  `kinference-resources`. The controller writes the status. The router
  reads the snapshot. `kinfctl` gets it for free.
- A new engine kind. Put the metric names in `scrape` and the event
  parsing in `ingest`.
- A new admin endpoint. Put it in `admin`. It reads snapshots and never
  writes router state.
- Anything that talks to the API server. Put it in the controller, and go
  through `api::ApiServer`, never a `kube::Api` of its own.

## Rules for a move

- Behaviour stays the same. Tests, clippy and fmt stay green after every
  commit.
- One structural change per commit. Move, test, commit. Rename, test,
  commit.
- No constructor takes more than six arguments. Group the handles in a
  struct that `server` builds once.
- Add a trait only where two implementations exist. `Extension` in
  `gateway-extension` is the one exception: the pick is its only
  implementation outside the tests.
- A module's `//!` header says what the module owns and the one rule that
  a caller must respect. The crate's `lib.rs` lists its modules, one line
  each.

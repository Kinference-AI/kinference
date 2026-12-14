---
status: implemented
date: 2026-12-10
author: Zahari Dichev
issue: 318
---

# Pick in gatewayd and remove the Picker service

## Summary

gatewayd picks the destination of a request in its own process, as a
core part of the proxy. Kinference becomes gatewayd's control plane
and serves no request. Kinference keeps the KV event ingest and the
scrape, and sends pools, worker sets, workers, cached blocks and load
on the config stream. The `Picker` service, its proto and the selector
extension go away.

## Why

An operator who runs gatewayd in front of Kinference pays for each
request with four to five calls to the `Picker` service, and the body
travels to Kinference and back. The reports after the response go
through a queue of 256 entries. When the queue is full, the selector
drops the report, and the pick's in-flight state stays until the
600-second sweep.

## Today

- The selector in `crates/gateway-extension-impls/src/kinference.rs`
  calls `PushBody`, `Pick` and `PullBody` for each request, and later
  `ReportFirstToken` and `ReportFinalToken`, or `Abort`.
- `lifecycle::pick_and_record` in `kinference-router` runs the pick.
  The pick reads the policy snapshot, each pool's worker registry and
  index, the last scrape, the in-flight trackers, the profile and the
  provider health.
- Ingest feeds the index through one call, `indexer.apply_event`, with
  block hashes. Token ids stop in ingest.
- The scrape polls each worker once a second and keeps a 30-second
  history.
- The config stream sends binds, listeners, routes, backends, secrets
  and extensions. The publisher builds a whole snapshot on each change
  and sends the difference. A client that lags 64 updates receives
  `data_loss` and takes a full sync.
- ARCHITECTURE.md says that no gateway crate depends on a Kinference
  crate.

## Proposal

### Where the code lives

- `kinference-fleet-state`, a new crate, holds the read side of the
  fleet: pools and the pool registry, the worker registry, the model
  index, the store of load samples, the in-flight trackers, the
  profile types, the gauges of the index, and the `sync` and `metrics`
  helpers. The crate has no `zmq` and no HTTP client. The move changes
  no behaviour, and splits three types. The pool leaves the pool
  manager and its hooks behind. The pool spec and the worker entry
  stop naming discovery's config. The store of load samples leaves the
  poller behind.
- `kinference-fleet` keeps discovery, the coordinator, ingest and the
  scrape poller, and writes into the new crate's types.
- `kinference-router` loses the gRPC handlers, the body store and the
  proto. The crate keeps the pick, the tokenizer, the observations and
  the pick's metrics, and imports `kinference-fleet-state` instead of
  the fleet.
- `gateway-state` holds the fleet state that gatewayd rebuilds, in the
  store that holds the config today. gatewayd then has one store, and
  the store resolves a route's reference to an inference pool as it
  resolves a reference to a backend. `gateway-state` imports
  `kinference-fleet-state` and `kinference-policy`.
- The store holds each pool as a handle to the pool type of
  `kinference-fleet-state`, and that type has its own locks. A change
  to a pool, a worker set or a worker takes the store's lock, as a
  change to a route does. A block event or a load sample goes through
  the pool's handle and does not take the store's lock.
- `gateway-cp-client` writes the store. `gateway-runtime` reads the
  store, imports `kinference-router` and calls the pick.
  `gateway-runtime` also holds the pending observations and the health
  of each provider, because both are types of `kinference-router`.
- The server crate no longer starts the router, and Kinference opens no
  gRPC port for requests. The admin listener's policy API keeps its
  imports from the router, and explains a pick without requests in
  flight and without provider health.

### State on the config stream

`Upsert` and `Remove` gain five kinds. Each kind follows the existing
rule: the full state on connect, then changes.

| Kind | Holds |
|---|---|
| Inference pool | The pool as `resolve` returns it: its destinations, the source of its `InferencePolicy`, and the pool's resource version. A provider destination holds its models, its API, its path and its backend. |
| Worker set | The pool that the worker set belongs to, its aliases and labels, and the values of its profile. |
| Worker | The worker's id, its worker set, its two addresses, its models with their context lengths, and its block size. |
| Worker load | The worker's last sample and the two 30-second means that the policy reads. |
| Pick settings | The settings of the pick in Kinference's config: the tokenizer, the body limits, the tenant header, the metric labels and the lifetime of an observation. |

gatewayd compiles the policy source with `kinference-policy`, as the
controller does, and builds the policy snapshot from the pools without
a run of `resolve`. gatewayd stamps a worker's load when the load
arrives, and the render tokenizer orders workers by that stamp.

Cached blocks are events, not resources. `ConfigUpdate` gains a list of
block batches. A batch names one worker and holds that worker's stored,
removed and cleared events as block hashes, with one sequence number
for each event. Kinference numbers the events itself, because
Kinference adds cleared events that the engine never sent. A stored
event holds what the index's stored event holds today: the parent
hash, the start position, and for each block the engine's hash and the
hash of the block's tokens.

- On connect, Kinference sends each worker's blocks as a dump in
  chunks of at most 1 MiB, and marks the dump's end with the sequence
  number that the dump reflects. Kinference reads a dump from the
  index's `dump_events`.
- gatewayd replaces a worker's blocks when the worker's dump ends, and
  keeps the earlier blocks until then. A worker that gatewayd sees for
  the first time is not ready until its first dump ends.
  `sync_complete` does not wait for the dumps.
- A change of a worker's block size travels as a cleared event in the
  worker's sequence, followed by the worker's upsert.
- The publisher does not handle block batches and load. The fleet
  hands each event that ingest applies, and each sample that the
  scrape stores, to the stream server.
- For each stream, the server keeps only the latest load of a worker
  and a bounded queue of block events. The server sends the load of
  all workers in one message, at most once a second.
- When the queue overflows, the server dumps the affected workers
  again. The stream stays open, and config updates go out between the
  chunks of a dump.
- A gap in a worker's sequence is a defect, because the stream itself
  is ordered. gatewayd then closes the stream and takes a full sync.

### The pick in gatewayd

`HttpRouteUpsert` gains a reference to an inference pool, and Kinference
sets it on every route that it sends. For such a route,
`gateway-runtime` buffers the body up to the limits in the pick
settings, runs the pick, writes the chosen model into the body and
dials the destination. A body over the limit gets a 413.

- gatewayd tokenizes as Kinference does today: with the local
  tokenizer, or with a render call that sends the prompt to a worker
  of the pool. Local tokenizing runs off the request tasks, on a pool
  with one slot for each core. The chart mounts the tokenizer files
  into gatewayd's pod.
- gatewayd counts its own requests in flight. The stored events of the
  stream clear a dispatched prefix, as ingest's events do today.
- `gateway-runtime` reads the first token and the usage from the
  response and finishes the observation in process, without a queue.
- gatewayd learns a provider's health from the responses that it sees.
  Kinference no longer knows a provider's health.
- gatewayd runs the sweeps of expired observations and of provider
  health, and warms the tokenizers.
- gatewayd records the pick's metrics and the observation events under
  the names that Kinference uses today. gatewayd creates one
  `prometheus` registry for the Kinference crates. gatewayd's
  `/metrics` serves that registry's families and the families of
  gatewayd's own `prometheus-client` registry in one body.
- When no worker of a model is ready, the request gets a 503.

### What goes away

- The `Picker` service, `kinference.proto` and both of its copies.
- The `kinference_selector` extension class and the selector extension
  on the stream.
- The body store, the gRPC handlers and the report queue.
- `gateway.selector` in the config, the gRPC port of the Service, and
  the liveness probe on that port.
- The chart's `extension.yaml` and its values.
- The pick's and the report's metric families on Kinference, with
  their dashboard panels.
- The health of a provider in the `InferenceProvider` status.

### Limits

- gatewayd works only with Kinference as its control plane. A gateway
  that calls the `Picker` service no longer works with Kinference. A
  gatewayd that reads its config from a file has no fleet state and
  serves no inference pool.
- Each gatewayd replica counts only its own requests in flight.
- The design assumes one replica of Kinference, as the config stream
  does.
- When the stream is down, gatewayd picks from the last state that it
  received.
- Kinference and each gatewayd replica hold a copy of the index of
  cached blocks, so each replica adds the memory of one index.
  gatewayd's copy trails Kinference's copy by the delay of the stream.
- The gatewayd binary gains four dependencies that only Kinference has
  today. `tokenizers` and `minijinja` turn a prompt into token ids.
  `reqwest` makes the render call to a worker. `dynamo-kv-router`
  provides the index and the block hash function.

### Invariants

- The gateway crates: `gateway-state`, `gateway-cp-client` and
  `gateway-runtime` may import `kinference-policy` and
  `kinference-fleet-state`. Only `gateway-runtime` may import
  `kinference-router`. No gateway crate imports the fleet, the
  controller or the config stream. The gateway crates then depend on
  `kube` only for the derive macro of the CRD types, and hold no
  client.
- Locking: a block event or a load sample never takes the lock of
  gatewayd's store.
- Import direction: `kinference-fleet-state` imports
  `kinference-policy`. The fleet and the router import
  `kinference-fleet-state`. The router no longer imports the fleet.
  The server crate imports the router only for the policy API.
- Metrics: each process has one `prometheus` registry for the
  `kinference_` families.
- Who talks to the API server: only the controller does.
- Who writes: the change adds no write to the API server.
- Purity: `resolve` and the picker do not change. `commit` still writes
  under the pool's pick lock.
- The edges: the render tokenizer keeps its `reqwest` client. `tonic`
  leaves the router.
- The config stream: `Watch` still sends nothing before the
  publisher's first publish.

## Alternatives considered

**Keep the `Picker` service next to the pick in gatewayd.** A listener
would choose its path, and both processes would run the pick. Two
picks need a second shared crate, a pick that takes its clock and its
random numbers as arguments, a test that compares the two processes,
and two sets of the same metrics. A benchmark against the commit before
the change gives the comparison without that code.

**A second extension class.** An extension receives only its config
blob and the route's targets, and `ExtensionCache::for_route`
configures an extension again for each revision of a route. An
extension can therefore not hold the index.

**A second stream for the fleet state.** A stream of its own would
give the block events their own flow control and their own resync. The
proposal reaches both with one queue for each stream and one dump for
each worker, and gatewayd keeps one connection and one sync rule.

**A gateway crate of its own for the fleet state.** `gateway-state`
would keep its six small dependencies, and the crates that import it
would not compile the index. gatewayd would then hold two stores, and
a route's reference to an inference pool would cross from one store to
the other. gatewayd works only with Kinference, so a store without the
fleet state serves no second user.

**Let gatewayd subscribe to the workers' KV events.** Dynamo's router
does so. gatewayd would then need discovery and a ZMQ socket for each
worker, and every replica would run its own ingest and replay.

## Prior art

Sources read on 2026-12-10.

**NVIDIA Dynamo**, `ai-dynamo/dynamo`,
`docs/fern/pages/developer-guide/knowledge-base/modular-components/router/router-design.md`
and `router-operations.md`, and `dynamo-kv-router` 1.7.0. The frontend
holds the KV router in process, and the router subscribes to the
workers. Each worker numbers its events. On a gap, the router asks that
worker for a dump of its tree with the number of the last event, and
replaces only that worker's blocks. Kinference adopts the sequence and
the dump for each worker. Kinference does not let gatewayd subscribe to
workers, because gatewayd has no discovery.

**Gateway API Inference Extension**,
`docs/proposals/004-endpoint-picker-protocol/README.md` and
`docs/proposals/0602-prefix-cache-aware-routing-proposal/README.md`.
The endpoint picker stays outside the proxy, because the project does
not own the proxy. Kinference owns gatewayd. The prefix cache proposal
rejected an index that the model server reports, for the bandwidth and
the engine changes. vLLM already publishes the events. No project that
we read sends block hashes through a control plane. The volume of block
events on the config stream is an open question below.

**llm-d**, `llm-d/llm-d-kv-cache`, `docs/architecture.md`. The index is
a library inside the process that scores, and a replica converges from
the events alone, with no resync. Kinference also puts the index inside
the scoring process. Kinference keeps a resync, because a missed
cleared event leaves blocks in the index that no later event removes.

**Linkerd**, `linkerd/linkerd2`,
`controller/api/destination/endpoint_translator.go` and
`policy-controller/k8s/index/src/outbound/index.rs`. The destination
controller queues updates and closes a stream whose queue overflows.
The policy controller keeps only the latest value for each reader.
Kinference adopts the latest value for load and a queue for block
events. Kinference dumps a worker again instead of closing the stream,
because a full sync would dump every worker.

**Kubernetes API**, `kubernetes.io/docs/reference/using-api/api-concepts/`.
A watch can send the initial state as events and end it with a
bookmark. The dump of a worker follows the same shape. Kubernetes keeps
a history of events to resume from, and Kinference dumps the worker
again instead.

## Operator-visible changes

- Removed: the `Picker` gRPC port, `gateway.selector`, the chart's
  `extension.*` values, and the health of a provider in the
  `InferenceProvider` status. The operator reads a provider's failures
  from gatewayd's metrics.
- Moved to gatewayd: the pick's and the report's `kinference_`
  families, the `kinference::observation` events, and the tokenizer
  files. The operator points the dashboards and the predictor refit at
  gatewayd. The settings of the pick stay in Kinference's config.
- Proto: the five kinds, the block batches and the pool reference of a
  route.
- gatewayd needs more memory, for the index, and more CPU, for
  tokenizing.

## Compatibility and rollout

The change keeps no compatibility. A gateway that calls the `Picker`
service stops working, and so does a gatewayd from before the change.
The controller keeps writing `BackendBinding` objects. The binding
writer stops naming the selector extension.

Kinference and gatewayd ship in one image, and the operator upgrades
both in one release. For a rollback, the operator installs the previous
release of both.

## Break-down

- Move the fleet's read side into `kinference-fleet-state`. Done: the
  metrics and the smoke test show no change.
- Hold the fleet state in `gateway-state`, and send inference pools,
  worker sets, workers and the pick settings on the stream. Done:
  gatewayd's `/metrics` serves `kinference_workers` with the same
  count as Kinference's, and requests still go through the `Picker`
  service.
- Send cached blocks on the stream. Done: gatewayd's
  `kinference_index_blocks` follows Kinference's, and comes back to it
  after a restart of either process.
- Send worker load on the stream. Done: gatewayd's load gauges for a
  worker follow the worker's scrape.
- Pick in gatewayd for a route with a pool reference. Kinference does
  not send the reference yet. Done: requests still go through the
  `Picker` service, and gatewayd's `/metrics` serves the pick's
  families at zero.
- Send the pool reference and stop sending the selector extension.
  Done: on the kind cluster, a chat completion and a request for a
  provider's model succeed, gatewayd's `kinference_picks_total` rises,
  and Kinference receives no `Picker` call.
- Remove the `Picker` service, its proto and the selector extension.
  Done: Kinference opens no gRPC port for requests, and the smoke test
  passes.

## Open questions

The volume of block events. No metric in the tree gives the rate of
block events for each worker. The size of the bounded queue and the
batching interval need a measurement on a loaded cluster before the
pull request that sends cached blocks.

Stale load. When the stream is down, gatewayd picks from the last load
that it received, and the design sets no expiry.

Offloaded blocks. Pull request #294 adds a storage tier to each indexed
block. A block batch needs a tier field if that pull request merges
first.

Provider health in the status. A message from gatewayd to Kinference
could bring the health back into the `InferenceProvider` status. The
design leaves that message to a later change.

The end-to-end suite. The suite in the separate repository tests the
path through `gateway-cp` and the `Picker` service, and the `e2e` check
fails from the pull request that removes the service.

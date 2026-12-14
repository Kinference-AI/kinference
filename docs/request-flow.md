# Request flow

How Kinference runs, in order: the boot sequence, one pick in gatewayd
from the buffered body to the reported tokens, and the loops underneath
that keep the fleet and the policy current. [ARCHITECTURE.md](../ARCHITECTURE.md) says what
each module owns; this page says only when each module runs.

## Boot

`server::run` does the following, in this order.

1. Load and validate the config from the path on the command line. This
   is the only read of the environment.
2. Bind the gRPC listener, so that a port clash fails before anything else
   starts.
3. Create the one Prometheus registry. Every subsystem below registers its
   families in it.
4. Create the policy store, if policy is enabled, and the store of
   provider health. The policy store starts empty, and `/readyz` reports
   not ready until the control plane has filled it.
5. Build the discovery factory from the controller crate. Through the
   factory, the fleet gets Kubernetes discovery without holding a client.
6. Call `Fleet::new`, which builds the pool registry, the model index, the
   scrape registry, the coordinator and the pool manager. Nothing runs
   yet; the handles exist so that the server can build the router against
   them.
7. Call `KinferenceService::start`, which builds the tokenizer, the scoring
   reads over the fleet handles, the body store and the observations. It
   also spawns the two sweeps that expire bodies and observations past
   their TTL.
8. Call `Fleet::start`, which materializes the worker sets that the config
   declares and runs the coordinator loop. From here on, the coordinator
   can add workers.
9. Call `controller::start`. It connects to the API server and runs the
   worker-set watch (or, with Kubernetes off, only the reap sweep), then
   the CRD watch, the elector, and the status and binding writers. It
   returns a handle, and the server awaits the handle's `shutdown` at the
   end.
10. Call `admin::spawn`, if the config sets an admin address. The admin
    listener serves `/readyz`, `/metrics` and the read-only policy API.
11. Log that kinference is ready and serve the `Picker` service until
    SIGTERM or SIGINT arrives.

Shutdown runs in reverse. The signal stops the gRPC server from accepting
requests. The server cancels the token that it gave every task. Then
`Controller::shutdown` waits a bounded moment for the elector to vacate
its Lease, so that a peer can take over without waiting for the Lease to
expire.

## One pick

gatewayd picks in its own process. Kinference sends each route with a
reference to an inference pool, and `gateway-runtime` adds the pick as
the last instance of such a route. The pick reads the fleet state and the
policy that the config stream delivers to gatewayd's store. The code of
the pick is in `kinference-router`, and gatewayd calls it through
`proxy::pick` in `gateway-runtime`. Kinference still serves the `Picker`
service, and gatewayd never calls it.

gatewayd derives the API call of each request from the path of the
client's request, and never guesses it from the body. The three API calls
are a chat completion, a Messages request to `/v1/messages`, and a
token-count request to `/v1/messages/count_tokens`. The steps below are
the same for the three API calls, except where a step names one of them.

```mermaid
sequenceDiagram
    participant C as client
    participant G as gatewayd
    participant W as worker
    participant K as Kinference
    C->>G: request
    Note over G: buffer the body
    Note over G: parse, resolve, score, select, commit
    G->>W: request, body possibly rewritten
    W-->>G: first token
    Note over G: finalize the observation
    W--)K: KV events, over ZMQ to ingest
    K--)G: block batches, on the config stream
    W-->>G: final token
    Note over G: record the usage and the ITL
    G-->>C: response
```

### Buffer

gatewayd answers 500 when its store holds no pool under the route's
reference, and 503 until the first pick settings have arrived and the
router has started. Otherwise gatewayd buffers the request body. A body
over `body_max_request_bytes` gets a 413. When the buffered bodies of all
requests together pass `body_max_total_bytes`, the request gets a 503.

### Pick

The pick calls `KinferenceService::pick`, which mints a `response_id` and
calls `service::lifecycle::pick_and_record`. That function runs five
steps. Each step is a method whose typed result the next step consumes.

1. Parse. The service parses the body into a JSON tree and keeps it as a
   tree, so that unknown fields survive the later rewrite. The body must
   have a `model` field; it needs nothing else.
2. Resolve the model. `auto` and declared aliases become a concrete model,
   and the model index says which pools serve that model. A provider in
   the named `InferencePool` may serve a model that no local pool serves,
   so the service checks for one before it refuses the request. The
   pick-time rewrites in `pick_body` happen here. They set the resolved
   model, and for a streaming chat completion they set
   `stream_options.include_usage`, so that the final usage block exists
   for gatewayd to read later. A Messages stream always reports
   usage, so a Messages body and a token-count body get only the
   resolved model. For a chat completion, the service takes the
   chat-template inputs from the serialized body.
3. Score the groups. When the request names a pool that the policy
   snapshot holds, this step scores nothing, and the policy scores in
   step 4. Otherwise, for a pool that serves the model,
   `service::scoring::score_workers` takes the ready workers and tokenizes
   the prompt through the pool's tokenize mode: in process, through vLLM's
   `/render`, or both, compared. A Messages request always goes to
   vLLM's `/v1/messages/render`, whatever tokenize mode the pool has.
   Then, for each block size among the
   workers, it hashes the tokens into blocks and matches the blocks
   against the pool's radix tree, which gives the cached-prefix overlap
   for each worker at the worker's own block size. A worker that has
   published no KV event yet has no block size. Scoring counts that
   worker's blocks at the block size that most of its peers have, with no
   block matched. When no worker of the pool has a block size, scoring
   counts no blocks. The
   last scrape sample gives each worker's load. A render tries up to three
   workers. If all of them fail, the service renders the model on the next
   pool that serves it, and on no pool after that one. If that render fails
   too, scoring falls back to load alone rather than failing the pick. The
   service scores every other pool that serves the model with the same
   tokens, or on load alone when no render succeeded.
   A token-count request never reaches the model, so
   scoring tokenizes nothing for it and scores each worker on load alone.
4. Select. With no `InferencePool` named, or with policy disabled,
   `best_group` ranks the scored pools, and the winner's group goes on to
   the commit. With a pool named, `service::policy_driver::policy_select`
   runs the compiled `InferencePolicy` over a snapshot of pools, worker
   sets and providers. It first starts one render call for each upstream
   model that a reachable route could use, all at once, with the body
   naming that model. A route is reachable when its rule could match once
   the prompt's token count is known, and no earlier rule is sure to match
   without falling through. The policy then waits only for the renders
   that it needs. When a rule tests `inputTokens`, the count comes from
   the first render to finish. Each rule waits for its own models when the
   policy reaches that rule. When a model's render fails, the policy
   renders that model on the next pool that serves it, alongside the other
   models' renders. Each render runs as its own task. The policy cancels a
   render as soon as the token count rules out every rule that uses its
   model, and it cancels the rest when the pick returns. The policy
   flattens the candidates per endpoint, fits each local candidate against
   its endpoint's context window using that model's own token count,
   applies the exclusions, and ranks the rest. A
   candidate whose render failed is taken to fit, and the fit never
   applies to a provider. A provider is a candidate only
   when its `api` matches the API call: an `Anthropic` provider for a
   Messages request or a token-count request, and an `OpenAI` provider
   for a chat completion. The policy gets no input token count for a
   token-count request. Ranking holds no pool lock, because
   candidates may span pools, so the ranking's input may miss one
   concurrent pick. The winner is either a local group or a provider. If
   the policy chose a model other than the one that the body names, the
   service rewrites the body again.
5. Commit. This step runs under the winning pool's `pick_lock`, the only
   critical section on the request path. The picker in `picker` takes each
   worker's scores, in-flight count and dispatched prefixes, computes the
   layered overlap and the predicted wait for each worker, and chooses the
   endpoint. Then the service does the bookkeeping:
   - It raises the in-flight count for that endpoint.
   - It records the prompt's prefix as dispatched, so that the next pick
     credits this worker before the engine's events land.
   - It stashes a `PendingObservation` with the prediction under the new
     `response_id`.
   - It increments the routed counter.

   For a token-count request, the picker reads the in-flight counts as
   load, and the service only increments the routed counter.

   When a provider wins, the service skips the lock and the fleet
   bookkeeping and records a provider pick instead. For a token-count
   request, the pick has no provider path, and gatewayd keeps the path
   that the client sent.

A request that names a model that no ready worker and no provider serves
gets a 503. A body that the service can't parse gets a 400, and a request
that the policy rejects gets a 403.

### Dispatch

For a worker, gatewayd dials the endpoint that the pick chose, which must
be an endpoint of a backend of the route. For a provider, gatewayd dials
the backend of the provider's `GatewayBackend` on the provider's path.
gatewayd sends the rewritten body when the pick rewrote it, and the
client's body otherwise.

### First token

The pick reads the response as it passes. For a chat completion, the
first token is the first chunk of the response body. For a Messages
stream, the first token is the first delta event. For a Messages response
that is one JSON document and for a token-count response, the first token
is the end of the response. The pick then calls
`KinferenceService::first_token`, which calls `Observations::finalize`.
`finalize` takes the pending observation back, releases the in-flight
count that the observation held, and logs an event of predicted versus
observed latency under the `kinference::observation` target. A provider
pick has no pending observation, so for a provider the report feeds
provider health instead.

A local token-count pick left no state, so the report finds nothing. For
a provider, the report feeds provider health and releases the record of
the pick.

### Final token

When the response ends, the pick calls `KinferenceService::final_token`
with the served model and the token counts that it read from the
response, and with the histogram of inter-token latency. The service
records them as request-path metrics and, for a provider, as feedback on
that provider. A token-count response has no usage, so the pick makes no
final report for it.

### Abort

A picked request ends with exactly one of the final report and the abort.
The pick calls `KinferenceService::abort` when gatewayd answers the
client itself, for example after a failed dial, and when the client
leaves before the response starts. The abort releases the pending
observation and its in-flight state, and logs no observation event. The
service counts the reason and, for a provider, folds it into provider
health. Only a 5xx that gatewayd answered for a provider pick counts
against the provider.

### Backstops

The observation sweep expires pending observations past their TTL and
releases their in-flight state. `KinferenceService::start` runs the sweep
on a fixed interval, in gatewayd from the first pick settings on.

## The loops underneath

### Workers arriving and leaving

Each pool's discovery task is the source of truth for which workers exist.
In Kubernetes that task is `controller::discovery::KubeDiscovery`. It
watches the EndpointSlices of the worker set's Service, derives the set of
Ready endpoints on every event, and diffs that set against the endpoints
that it has already announced. A worker's identity is a hash of the pod's
UID, so a restarted pod is a new worker, and Kinference sees its cache as
empty.

Each `WorkerChange` lands in the coordinator's inbox. On `Added`,
`fleet::coordinator` registers the worker in the pool's registry and in
the fleet-wide indexes. Then it spawns the worker's two tasks, under a
cancellation token for that worker: the ZMQ ingest listener in `ingest`,
and the metrics poller in `scrape`. The poller fetches `/v1/models` once
right away, to learn the worker's models and engine. On `Removed`, or on
an eviction request, the coordinator cancels those tasks and drops the
worker from every store, but only if the pool that asks is the one that
registered the worker.

The metrics poller sends an eviction request when the worker's
`/v1/models` list disagrees with the pool's canonical set. The poller
sends the request over the eviction channel, and the coordinator does
the teardown, so the lifecycle logic stays in one place. No KV event
leads to an eviction. The ingest task skips an event that it can't
index and counts the skip in `kinference_kv_events_skipped_total`.

### KV events

For each worker, the ingest task holds a SUB socket for live events and a
DEALER socket for replay. The task applies each frame's events to the
pool's radix tree and to the tracker of in-flight prefixes. The tracker
retires a dispatched prefix block by block, as the engine's stored events
land. A gap in the sequence numbers makes the task request a replay; it
applies the replayed events in order, and then the live frame.

### Metrics

For each worker, the poller fetches `/metrics` on the configured interval
and `/v1/models` less often, and records the sample in the scrape registry
that scoring reads. The worker registry takes the models that each worker
reports, and the pool's claim on those models goes into the model index.
That claim is what makes a model routable.

### The control plane

`controller::start` runs these tasks, all through `api::ApiServer`.

- The worker-set watch. Every `InferenceWorkerSet` event wakes it up. It
  re-derives the desired pools from the whole store and hands them to the
  pool manager's `reconcile`, which creates, updates and retires pools.
  When a set names an unknown profile, the watch
  rejects that set alone, reports the rejection on the set's status, and
  goes on with the rest. Reconciling waits until the initial list
  completes, because a partial store would retire every pool and discard
  its prefix cache. The reap sweep runs regardless.
- The policy watch. Reflectors on `InferencePool`, `InferencePolicy`,
  `InferenceWorkerSet`, `InferenceProvider`, `HTTPRoute` and
  `ReferenceGrant` feed `kinference_policy::resolve`, a pure function over
  their contents. The watch publishes the result into the policy store
  that the pick path reads, but only after every kind has listed once. A
  seventh reflector, on `Service`, gives the snapshot port numbers but
  doesn't hold up publishing.
- The elector. Each deployment has one Lease. The holder renews it inside
  a grace window, a rival waits for it to expire, and a clean shutdown
  vacates it. The elector reports leadership on a boolean watch channel.
  With election disabled, the channel is simply true.
- The status writer. It computes status for the policy resources from the
  snapshot and the live state of the pools. It patches only what differs
  from its last write; otherwise its own watch would wake it forever. A
  conforming gateway programs no route until the pool reports
  `Accepted=True`, so nothing routes until the status writer has run
  once.
- The binding writer. It writes one `BackendBinding` for each
  `InferencePool`, with the pool's name and in the pool's namespace. The
  binding translates the pool's destinations into kinds that the gateway
  can resolve.

Leadership gates only the two writers. The watches and the elector run on
every replica, and routing never waits on any of them.

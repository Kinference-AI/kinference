# Local development

How to run Kinference on a kind cluster on your own machine, point it at
a real vLLM worker, and watch Kinference discover the worker, ingest the
KV-cache events that the worker publishes, and write status. CI runs the
same loop, through the recipes in the [justfile](../justfile).

## What you need

`docker`, `kind`, `kubectl`, `helm` and `just`. Docker builds the image,
so you need the Rust toolchain only for `just lint` and `just test-unit`;
on the host those two also need `g++`.

The first `just image` compiles every dependency and takes a while; BuildKit cache mounts keep later builds incremental. The
worker below pulls a CPU vLLM image of about 600 MB and requests 500m CPU
and 1 GiB of memory.

## Bring it up

```sh
just up
```

The recipe builds `kinference:latest`, creates the kind cluster
`kinference-smoke`, loads the image into the cluster, installs
`charts/kinference-crds` and `charts/kinference` from source into the
`default` namespace, and waits until both Deployments are Available. kind
makes `kind-kinference-smoke` the current kubectl context.

The recipe installs the chart with
[tests/e2e/values.yaml](../tests/e2e/values.yaml). Every release runs one
gatewayd, which serves the oldest pool of the release namespace on
`dataPlane.inboundPort`, 8080. In the kind cluster that pool is
`default/smoke`. The cluster needs no Gateway API CRDs and no other
gateway. The section "A full request path" sends a request through
gatewayd.

## Add a worker

```sh
just test-smoke
```

The recipe applies the manifests in
[tests/e2e/manifests](../tests/e2e/manifests) and runs
[tests/e2e/smoke.sh](../tests/e2e/smoke.sh). The manifests are:

- `dummy-vllm.yaml`: vLLM on CPU with `--load-format dummy`, serving
  `HuggingFaceTB/SmolLM2-135M-Instruct` with random weights. The responses
  are garbage, but `/metrics`, `/v1/models` and the KV events on port 5557
  are real. The CPU backend uses 128-token blocks.
- `workerset.yaml`: the `dummy` InferenceWorkerSet. It points at the
  `dummy-vllm` Service and declares the alias `dummy`.
- `pool.yaml`: the `smoke` InferencePool, with that worker set and the
  providers as its destinations.
- `provider.yaml`: three InferenceProviders. `vllm` and `keyed` have the
  `dummy-vllm` Service as their `baseURL`, and `keyed` names an API key
  in the Secret `smoke-provider-key`. `bad` has a `baseURL` that
  Kinference rejects.

The script then waits for the worker, port-forwards Kinference and the
worker, checks that `/readyz` reports a ready endpoint, sends one long
completion so that vLLM stores full blocks and publishes events, waits
until `kinference_index_blocks` rises above zero, and checks that the
worker set is `Accepted`. The script then sends one chat completion to
gatewayd's listener. gatewayd makes the pick in its own process, so the
script checks that
`kinference_picks_total{api="chat_completions",outcome="ok"}` on
gatewayd's `/metrics` rose by one. The script checks that the provider
`keyed` shows `ResolvedRefs=False` while its Secret is missing. The
script then creates the Secret, waits for `ResolvedRefs=True`, and sends
a request for the alias of `keyed`. The script also checks that
Kinference's `/metrics` serves no `kinference_picks_total`, and that the
Service of Kinference lists only the `admin` and `gateway` ports. Every
wait is bounded; when a step fails, the script says which step timed out.

You can also apply the manifests yourself and do the rest by hand:

```sh
kubectl apply -f tests/e2e/manifests
kubectl rollout status deployment/dummy-vllm --timeout=420s
```

## See it work

Port-forward both admin ports:

```sh
kubectl port-forward svc/kinference 9001:admin &
kubectl port-forward svc/dummy-vllm 8000:http &
```

`/readyz` reports the fleet:

```sh
curl -s localhost:9001/readyz
```

```
ready
worker sets: 1, with ready endpoints: 1
```

The log shows discovery and each worker that Kinference adds. At
`debug` it also shows the first scrape, and at `trace` every KV event:

```sh
kubectl logs deployment/kinference -f
```

Send a prompt that is longer than one block, then watch the index fill.
A short prompt publishes nothing, because vLLM stores only full blocks,
and a prompt that the engine has already seen publishes nothing either,
because its blocks are cached already. The smoke test has sent one
prompt, so use different text:

```sh
PROMPT=$(printf 'Every good boy deserves fudge and the cat sat on the mat by the fire tonight. %.0s' {1..60})
curl -s localhost:8000/v1/chat/completions -H 'content-type: application/json' \
  -d "{\"model\":\"HuggingFaceTB/SmolLM2-135M-Instruct\",\"max_tokens\":8,\"messages\":[{\"role\":\"user\",\"content\":\"$PROMPT\"}]}" > /dev/null
curl -s localhost:9001/metrics | grep -E '^kinference_(workers|index_blocks|index_events_total)[ {]'
```

Kinference refreshes `kinference_index_blocks` from a throttled dump of
the radix tree, so allow about ten seconds.

The custom resources and the read-only policy API show the controller's
view:

```sh
kubectl get inferenceworkersets,inferencepools
kubectl get inferenceworkersets dummy -o yaml
curl -s localhost:9001/api/policy/context | jq
```

`context` lists every pool with its destinations and its live candidates,
which are the inputs that an `InferencePolicy` is written against.
`kinfctl check` reads the same resources from the cluster to check a
policy draft; `kinfctl check --help` shows the invocation.

The fleet view shows the workers as this replica sees them:

```sh
curl -s localhost:9001/api/fleet | jq
```

```json
{
  "instance": { "pod": "kinference-7c9f8b6d5-x2x4k", "boot_id": "5f0c1e9a7b3d4c2e8f6a1b0c9d8e7f6a" },
  "observed_at": "2026-11-08T12:00:00.250Z",
  "models": [
    {
      "name": "google/gemma-4-12B-it",
      "aliases": ["gemma-4"],
      "context_window": { "min": 8192, "max": 8192 },
      "endpoints_ready": 2,
      "endpoints_not_ready": 0,
      "served_by": ["default/gemma-4-12b"]
    }
  ],
  "workers": [
    {
      "endpoint": "10.0.0.1:8000",
      "worker_id": "default/gemma-4-12b-0",
      "pod": "gemma-4-12b-0",
      "workerset": "default/gemma-4-12b",
      "models": ["google/gemma-4-12B-it"],
      "ready": true,
      "state": "ok",
      "kv_cache_usage": 0.42,
      "queued_prompts": 0.3,
      "observed_at": "2026-11-08T11:59:59.800Z"
    }
  ]
}
```

Each replica discovers the workers on its own, so the view is per replica:
a client that polls several replicas keeps, per worker, the row with the
newest `observed_at`. A value is `null` when it is unknown, such as
`kv_cache_usage` before the first scrape. `aliases` stays empty when policy
is off, since only an `InferenceWorkerSet` declares aliases.

The chart's headless Service lists every replica's admin port in its
EndpointSlices. The chart names that Service after the release, with an
`-admin` suffix: `kinference-admin` for a release named `kinference`.

## Iterate

A code change means a new image, which you load into the cluster, and a
restart. The chart pulls `IfNotPresent` on a fixed tag, so loading the
same tag again replaces the image:

```sh
just image
kind load docker-image kinference:latest --name kinference-smoke
kubectl rollout restart deployment/kinference
```

To change the config, upgrade the chart. The config is the `config` block
of [charts/kinference/values.yaml](../charts/kinference/values.yaml),
which the chart renders to JSON. A checksum annotation on the pod restarts
the pod when the rendered config changes:

```sh
helm upgrade kinference charts/kinference --reset-then-reuse-values \
  --set config.metrics_poll_ms=500
```

`--reset-then-reuse-values` keeps the values that the operator set and
takes every other value from the chart. `--reuse-values` keeps the
defaults of the chart that the release was installed from. Kinference
ignores a default that the config no longer reads, and runs on the
default in the code.

The same command sets the chart's other knobs: `logLevel` sets `RUST_LOG`
(`kinference=trace,dynamo_kv_router=trace` for KV-event debugging),
`logFormat` sets `KINFERENCE_LOG_FORMAT` to `text` or `json`, and
`enableReplay` makes Kinference fetch the event history on attach.

The unit tests and the lints run on the host, outside the cluster:

```sh
just test-unit
just lint
```

## Read the observations

For each streaming request, gatewayd logs one event with the predicted
and observed time to first token. The event goes to the
`kinference::observation` target at debug level, so it is off by default.
Each event names its worker set and profile, and it includes the profile's
predictor and picker settings. These events are the input for refitting a
profile's predictor coefficients. Turn them on with JSON logs, because the
text format does not quote its fields reliably. Helm splits `--set` values
on commas, so the comma inside `dataPlane.logLevel` needs a backslash:

```sh
helm upgrade kinference charts/kinference --reset-then-reuse-values \
  --set dataPlane.logFormat=json \
  --set dataPlane.logLevel='info\,kinference::observation=debug'
```

The events go wherever the cluster's log pipeline sends the pod's output.
A pipeline may sample, rate-limit or drop lines, so the events are a
sample of the traffic rather than a complete record. To read the events
from the current pod and write them to a file:

```sh
kubectl logs deploy/kinference-gatewayd \
  | jq -cR 'fromjson? | select(.target == "kinference::observation")' \
  > observations.jsonl
```

`observations::log_observation` in the router lists every field. Every
field is a number, a boolean or a string. `inflight_overlap_blocks` is a
list with one entry for each request in flight on the chosen worker. Each
entry counts the blocks that the new request shares with that in-flight
request. A log field can't hold a list. The event therefore records
the list as a JSON array inside a string, such as `"[5,3]"`, and
`inflight_dispatches` records the length of the list as a number. To
read the list as an array:

```sh
jq -c '.inflight_overlap_blocks | fromjson' observations.jsonl
```

The predictor counts prefill in tokens. A fit of
`attention_uncached_token_ms` and `attention_uncached_per_every_token_ms`
reads `input_tokens` and `overlap_tokens`, not the block counts.
`q_workload_tokens` is in tokens too. A
coefficient that was fitted per block at one block size `B` converts with
`a / B` and `c / B²`. Kinference ignores the per-block keys
`attention_uncached_block_ms` and `attention_uncached_per_every_block_ms`,
so a profile that still sets them runs on the per-token defaults.

## When it does not

- `dummy-vllm` stays Pending: the node has less than the 500m CPU and
  1 GiB that the worker requests. kind's own pods reserve most of a
  two-core machine.
- `/readyz` says `with ready endpoints: 0`: the worker is not Ready, or
  the Service's port names are not the names that the worker set
  declares. `kubectl get endpointslices -l
  kubernetes.io/service-name=dummy-vllm` shows what discovery sees.
- `/readyz` returns 503: policy is on and the CRD watch has not listed
  yet, usually because the CRDs chart is not installed.
- `kinference_index_blocks` stays 0: the prompt was shorter than a block,
  or someone set `KINFERENCE_DISABLE_INGEST`. Kinference learns each
  worker's block size from the worker's KV events and logs one INFO line
  with the `block_size` when it does.
  `kinference_kv_events_skipped_total` counts the events that ingest
  skips, by reason.

## A full request path

`just up` deploys gatewayd next to Kinference, and gatewayd takes its
config from Kinference's config stream. Once the worker set and the pool
from "Add a worker" exist, Kinference sends gatewayd the `smoke` pool,
and gatewayd serves the pool on `/v1/chat/completions`, `/v1/messages`
and `/v1/messages/count_tokens`, and the model names that a client can
send on `/v1/models`. gatewayd answers 404 on any other path,
and 503 on these paths while no pool exists. A second pool in the `default` namespace reports
`Accepted=False` with the reason `Conflicted`. gatewayd serves the second
pool only after the operator deletes `smoke`. Send a request to gatewayd's
listener:

```sh
kubectl port-forward svc/kinference-gatewayd 18080:8080 &
curl -s localhost:18080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"HuggingFaceTB/SmolLM2-135M-Instruct","max_tokens":8,
       "messages":[{"role":"user","content":"hi"}]}'
```

gatewayd picks a worker in its own process and forwards the request to
that worker. `kinference_picks_total` on gatewayd's admin port, 9002,
counts the pick.

A client asks for the model list at the same base URL it sends
completions to:

```sh
curl -s localhost:18080/v1/models | jq
```

```json
{
  "object": "list",
  "data": [
    {
      "id": "HuggingFaceTB/SmolLM2-135M-Instruct",
      "type": "model",
      "object": "model",
      "display_name": "HuggingFaceTB/SmolLM2-135M-Instruct",
      "created": 0,
      "created_at": "1970-01-01T00:00:00Z",
      "owned_by": "kinference",
      "context_window": 4096,
      "max_input_tokens": 4096
    },
    {
      "id": "dummy",
      "type": "model",
      "object": "model",
      "display_name": "dummy",
      "created": 0,
      "created_at": "1970-01-01T00:00:00Z",
      "owned_by": "kinference",
      "context_window": 4096,
      "max_input_tokens": 4096
    }
  ],
  "has_more": false,
  "first_id": "HuggingFaceTB/SmolLM2-135M-Instruct",
  "last_id": "dummy"
}
```

The list has each model name that a ready worker serves and each alias
that a worker set declares for such a name. Each entry has the fields
that Anthropic's model list and OpenAI's model list give a model, plus
the context window, so a coding harness can read the list through
either API. The answer names no worker set, worker or endpoint, so it
is safe to hand to a client. The list leaves out the models of an
`InferenceProvider`.

## Tear down

```sh
just down
```

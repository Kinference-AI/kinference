# Prior art

The projects whose design decisions bear on Kinference's own: the
engines it reads, the proxies it serves, the routers that have faced
some of the same questions, and the libraries it builds on. None of
them solves Kinference's problem, and each one made choices that
Kinference has to interoperate with, learn from or reject. Read the
ones that bear on a change before a design or an issue settles a
choice, and cite the file or document with its date. Add a project
here when a design cites it for the first time, and keep each entry to
what it is and where its design decisions are written down.

## The gateway

- Buoyant gateway, `BuoyantIO/gateway`. The proxy that gatewayd comes
  from. Its `design/` directory holds the extension and binding
  designs.

## Inference routing

- llm-d, `llm-d/llm-d` and `llm-d/llm-d-router`. The Kubernetes
  inference scheduler whose router is the external endpoint picker for
  the Gateway API Inference Extension. Designs live in `proposals/` in
  the first repo; the router's scoring, KV indexer and flow control in
  the second. Bears on scoring, the KV index and the block hash.
- Gateway API Inference Extension, `kubernetes-sigs/gateway-api-inference-extension`.
  The `InferencePool` API and the ext_proc protocol between a proxy and
  an endpoint picker. Designs in `docs/proposals/`. Bears on the
  pick and on the CRDs.
- NVIDIA Dynamo, `ai-dynamo/dynamo` and `ai-dynamo/enhancements`. The
  KV-aware router whose `dynamo-kv-router` crate Kinference depends on
  for the radix tree. Designs in the enhancements repo under `deps/`.
  Bears on the index and on KV event ingest.
- AIBrix, `vllm-project/aibrix`. A control plane for vLLM on
  Kubernetes with its own gateway plugins and routing. Designs in
  `docs/source/designs/`. Bears on the controller and the CRDs.

## Engines

- vLLM, `vllm-project/vllm`. The engine that publishes the KV events
  and the metrics that the fleet ingests and scrapes. Changes arrive as
  RFC issues. Bears on `scrape`, `ingest` and the tokenize modes.
- SGLang, `sgl-project/sglang`. The second engine kind on the roadmap,
  with its own KV event format. Bears on `ingest`.

## Proxies and the Gateway API

- Envoy, `envoyproxy/envoy`. The ext_proc filter is the protocol that
  every other endpoint picker speaks. Its docs under `docs/root/` and
  the api protos describe the body modes and the per-stage metadata.
  Bears on how a proxy holds a body for the pick.
- agentgateway, `agentgateway/agentgateway`. A Rust proxy that
  implements the client side of the inference extension. Designs in
  `design/`. Bears on the pick in the proxy.
- kgateway, `kgateway-dev/kgateway`. An Envoy-based gateway with the
  inference extension. Designs in `design/`. Bears on how another
  gateway serves an inference pool.
- Gateway API, `kubernetes-sigs/gateway-api`. The route and backend
  model that the inference extension builds on. GEPs in `geps/`. Bears
  on the CRDs.
- Envoy Gateway, `envoyproxy/gateway`. An Envoy-based implementation
  of the Gateway API. Its chart under `charts/gateway-helm/` scopes
  the controller's RBAC to watched namespaces. Bears on the config
  stream and on access to Secrets.
- NGINX Gateway Fabric, `nginx/nginx-gateway-fabric`. An NGINX-based
  implementation of the Gateway API that serves one Gateway for each
  class. Its `internal/` tree holds the conflict rule and the
  conditions. Bears on how a controller accepts one object of a kind.
- Istio, `istio/istio`. A service mesh whose control plane, istiod,
  pushes config and certificates to Envoy. `architecture/` and
  `pilot/pkg/xds/` describe the push debounce and the secret
  delivery. Bears on the config stream and on access to Secrets.
- Linkerd control plane, `linkerd/linkerd2`. The destination and
  policy controllers that stream endpoints and policy to the Linkerd
  proxy, in `controller/api/destination/` and `policy-controller/`.
  Bears on the config stream.
- Istio ztunnel, `istio/ztunnel`. The node proxy of Istio's ambient
  mode, with fixed listen ports and a stream of workloads and
  authorizations. `ARCHITECTURE.md` and `src/xds/` describe the
  stream. Bears on what the config stream sends.
- Consul, `hashicorp/consul`. A service mesh control plane that
  refuses a proxy whose version is too old, in
  `envoyextensions/xdscommon/`. Bears on version skew on the config
  stream.
- Protocol Buffers, `protobuf.dev/best-practices/dos-donts/`. The rules
  for a deleted field and for an unknown member of a oneof. Bears on
  changes to `config_stream.proto`.
- Kubernetes API, `kubernetes.io/docs/reference/using-api/api-concepts/`.
  The list and watch protocol, with resource versions, bookmarks and
  lists in chunks. Bears on how a stream sends a large initial state
  and then changes.
- Envoy AI Gateway, `envoyproxy/ai-gateway`. An Envoy-based gateway
  that translates between LLM API formats. Each backend declares its
  schema in `api/v1alpha1/`. Bears on API formats, on the provider
  `api` field and on metric labels.

## Rate limiting

- Kuadrant, `Kuadrant/kuadrant-operator`. A Gateway API policy layer
  whose `TokenRateLimitPolicy` charges the token counts that a
  response reports. Its design is in
  `doc/overviews/token-rate-limiting.md`. Bears on admission and
  settlement of token limits.
- Kong AI Rate Limiting Advanced, `developer.konghq.com/plugins/ai-rate-limiting-advanced/`.
  A gateway plugin that limits LLM tokens per window and per node or
  cluster. Bears on token costs and on dividing a limit across nodes.
- LiteLLM, `BerriAI/litellm`. An LLM proxy with token and request
  limits per key, user and team, in
  `litellm/proxy/hooks/parallel_request_limiter_v3.py`. Bears on
  reserving tokens at admission and reconciling them.
- NGINX, `nginx/nginx`. The `limit_req` module keeps its state in a
  named shared-memory zone that survives a reload. Bears on keeping
  limiter state across config changes and on evicting idle state.
- Linkerd proxy, `linkerd/linkerd2-proxy`. A Rust proxy with local
  rate limits built on `governor`, in
  `linkerd/proxy/server-policy/src/local_rate_limit.rs`. Bears on
  keyed limiter state in a Rust proxy.
- governor, `boinkor-net/governor`. The Rust crate for GCRA rate
  limiters with keyed state. Bears on the choice between a crate and
  a hand-written bucket.
- IETF RateLimit header fields,
  `datatracker.ietf.org/doc/draft-ietf-httpapi-ratelimit-headers/`.
  The draft standard for limit headers on a response. Bears on what a
  rejected client receives.

## API formats and telemetry

- Anthropic API reference, `platform.claude.com/docs`. The Messages
  schema, the stream events and the usage fields. Bears on the API
  calls that the gateway names and on what the gateway reports.
- OpenAI API reference, `developers.openai.com/api/docs`. The chat
  completion schema, the usage fields and the provider's rate limits.
  Bears on the usage that the gateway parses and on how clients
  expect limits to behave.
- The OpenAI and Anthropic SDKs, `openai/openai-python`,
  `openai/openai-node`, `anthropics/anthropic-sdk-python` and
  `anthropics/anthropic-sdk-typescript`. Their `_base_client.py` and
  `client.ts` decide when a client retries a 429. Bears on the status
  and headers of a rejection.
- OpenTelemetry GenAI semantic conventions,
  `open-telemetry/semantic-conventions-genai`. Attribute names and
  token accounting for LLM telemetry, in `docs/gen-ai/`. Bears on
  metric labels and on the token counts in a report.

## Kubernetes in Rust

- kube-rs, `kube-rs/kube`. The client, the runtime and the controller
  patterns that `kinference-controller` uses. Bears on the watch, the
  reconcile and leader election.

## Workspace layout

- Cargo, `rust-lang/cargo`. The reference page on the resolver says
  how one build unifies the features of several packages. Bears on a
  feature flag for a dependency of one binary.
- rust-analyzer, `rust-lang/rust-analyzer`. A flat `crates/` directory
  in which the folder name is the crate name. The post "Large Rust
  Workspaces" on `matklad.github.io` gives the reasons. Bears on how
  the workspace groups its crates.
- Neon, `neondatabase/neon`. A control plane, storage nodes and a
  proxy in one workspace, with one directory for each process and
  shared crates under `libs/`. Bears on the same question.
- Deno, `denoland/deno`. Directories by role and one product prefix in
  every crate name. Bears on the same question.
- Rust compiler, `rust-lang/rust`. Pull request 74862 moved every
  compiler crate in one change. Bears on the cost of a move.

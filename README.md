<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/kinference-logo-dark.svg">
    <img alt="[K]inference" src="docs/assets/kinference-logo-light.svg" width="420">
  </picture>
</p>

<h3 align="center">The inference control plane for Kubernetes and vLLM</h3>

<p align="center">
  <a href="https://github.com/Kinference-AI/kinference-releases/releases"><img alt="Release" src="https://img.shields.io/github/v/tag/Kinference-AI/kinference?label=release&color=6dcc2f"></a>
  <a href="LICENSE"><img alt="License" src="https://img.shields.io/badge/license-Apache_2.0-6dcc2f"></a>
  <a href="https://kinference.ai/docs/"><img alt="Documentation" src="https://img.shields.io/badge/docs-kinference.ai-6dcc2f"></a>
  <a href="https://github.com/Kinference-AI/kinference/discussions"><img alt="Discussions" src="https://img.shields.io/github/discussions/Kinference-AI/kinference?color=6dcc2f"></a>
</p>

<p align="center">
  <a href="https://kinference.ai/docs/getting-started/"><b>Get started</b></a> ·
  <a href="https://kinference.ai/docs/"><b>Docs</b></a> ·
  <a href="ARCHITECTURE.md"><b>Architecture</b></a> ·
  <a href="#benchmarks"><b>Benchmarks</b></a> ·
  <a href="https://github.com/Kinference-AI/kinference/discussions"><b>Discussions</b></a> ·
  <a href="CONTRIBUTING.md"><b>Contributing</b></a>
</p>

# [K]inference

🎈 Welcome to [K]inference! 👋

Kinference ("kay-inference") is an inference _control plane_ for Kubernetes and
[vLLM](http://vllm.ai). Kinference provides a single OpenAI- and
Anthropic-compatible endpoint that you expose to your users, and maps traffic to
that endpoint to vLLM instances on local GPUs _or_ external providers (including
through proxies like [LiteLLM](https://litellm.ai/)) in a consistent and
configurable way.

Kinference is designed to help you build a scalable, reliable _inference
platform_. It has tenant identity and quality of service classes built into
every request. It is model agnostic and GPU agnostic. It can scale to very large
fleets and very large volumes of traffic. It provides a full suite of
Prometheus-compatible metrics, including per-tenant token metrics such as TTFT,
ITL, and token usage.

Kinference is written from the ground up to handle the unique nature of LLM
inference requests. These requests are very different from "regular" HTTP or
gRPC requests for "regular" Kubernetes services--latencies can be wildly
variable, critical routing information is contained only in the body, etc.
Kinference has inference-specific logic for routing, load balancing, rate
limiting, admission control, and policy decisions.

Kinference is brought to you by [Buoyant](https://buoyant.io/). We've been
building production-grade Kubernetes infrastructure like
[Linkerd](https://linkerd.io/) for over a decade. Kinference applies that same
rigour and expertise to the brave new world of LLM inference serving.

## What you can do with [K]inference

- **Serve any model to any user.** Kinference sits in between inference
  consumers and producers (e.g. vLLM), and provides a layer of abstraction that
  allows you to map "requested models" to "served models" in a way that makes
  sense for your platform.
- **Get more out of your GPUs.** Kinference's KV-cache-aware load balancing
  minimizes latency and improves utilization--sometimes dramatically. (See
  benchmarks below.)
- **Get token-based platform metrics.** Kinference publishes time-to-first-token
  (TTFT), inter-token latency (ITL), and total latency for every request, by
  model, tenant, and QoS class, and ships with a Grafana dashboard.
- **Route by prompt, tenant, current GPU capacity, or anything else.**
  Kinference's declarative policies let you describe exactly how inference
  requests get handled in your system.
- **Burst excess capacity to cloud providers.** Kinference allows you to send
  requests to providers if your GPU pool is saturated.
- **And lots more.** Kinference has a rich and expressive policy language and is
  continually evolving and adding new functionality.

## Feature status

| Capability | Description | Status |
|------------|--------------|--------|
| KV-cache-aware load balancing | Optimize latency by sending requests to the worker with the lowest predicted TTFT, based on KV cache data, queue size, etc. | Available |
| Inference policies | Build declarative policies that match requests by model, tenant, QoS class, and token counts, and route or reject matching requests. | Available |
| Model aliases / Virtual models | Provide user-facing names for models or groups of models, e.g. `coding` or `deepseek`. | Available |
| External provider support | Send traffic to providers outside the cluster. | Available |
| OpenAI and Anthropic APIs | /v1/chat/completions and /v1/messages | Available |
| Inference metrics | Prometheus metrics for TTFT, ITL, request duration, and token counts, by model, tenant, and QoS class. | Available |
| Agentic policy creation | Agents can run `kinfctl check` to lint policies before applying them to the cluster. | Available |
| Admission control | Reject requests that would push performance beyond acceptable thresholds | In development |
| Token rate limiting | Per-tenant token limits. | In development |
| Semantic classification | Apply tags to requests, e.g. prompt complexity or PII, which can be used by policies | In development |
| In-process dashboard | A fancy dashboard | In development |

## Benchmarks

Kinference's KV-cache-aware load balancing can provide dramatically better
inference performance vs a Kubernetes Service. For example, recent benchmarks
showed a reduction of 65-95% in median TTFT, depending on workload type.

<p align="center">
  <picture>
    <img src="docs/assets/ttft_summary.png" width="1080">
  </picture>
</p>


| Result | Workload | Kubernetes Service | Kinference |
|--------|----------|--------------------|------------|
| **95% lower** median TTFT | Shared prefix, light load | 6.88 s | 0.31 s |
| **65% lower** median TTFT | Multi-turn, light load | 1.70 s | 0.59 s |
| **7.4× higher** peak goodput | Shared prefix, under load | 14.0 req/min | 103.0 req/min |
| **3.5× higher** peak goodput | Multi-turn, under load | 23.8 req/min | 82.7 req/min |
| **No added latency** at the median | No shared prefix, light load | 6.92 s | 6.83 s |

See the full [Kinference benchmark
write-up](https://www.buoyant.io/blog/distributed-inference-benchmarks-kinference-vs-plain-kubernetes)
for more.

## Architecture

<p align="center">
  <img alt="Kinference architecture" src="docs/assets/kinference-overview.svg" width="100%">
</p>

Kinference uses NVIDIA's [dynamo-kv-router](https://github.com/ai-dynamo/dynamo)
crate to handle cache events. See [ARCHITECTURE.md](ARCHITECTURE.md) and
[docs/request-flow.md](docs/request-flow.md) for more.

## Inference policies

Kinference provides an expressive policy language that allows you to control
exactly how requests are handled, based on model, tenant, QoS class, token
counts, state of the GPU pool, and more.

For example, this `InferencePolicy` keeps requests on your local GPU pool while
it has capacity, then bursts to a remote provider:

```yaml
apiVersion: kinference.buoyant.io/v1alpha1
kind: InferencePolicy
metadata: { name: burst-policy, namespace: inference }
spec:
  rules:
  - name: burst-to-cloud
    route:
      exclude:
      - name: drop-overloaded-workers
        drop:
          backend:       { type: Local }
          queuedPrompts: { greaterThan: 2 }
      select:
      - { type: Local,    minimize: PredictedTTFT }
      - { type: Provider, order: [bedrock, databricks] }
```

Inference policies can be generated by hand or agentically. The `kinfctl` CLI
allows agents to lint policies before applying them to the cluster. See the
[Kinference policy docs](https://kinference.ai/docs/reference/policy/) for more.

## Quick start

To install Kinference, you'll need a Kubernetes cluster, `kubectl`, and Helm.

The chart installs Kinference and gatewayd, the proxy that picks a worker
for each request. The values below give gatewayd one listener on port 8080
for the `InferencePool` named `chat` in the `default` namespace.

```sh
helm upgrade -i kinference-crds oci://cr.kinference.ai/kinference-ai/charts/kinference-crds --devel
helm upgrade -i kinference oci://cr.kinference.ai/kinference-ai/charts/kinference \
  --devel --wait -f - <<EOF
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
EOF
```

See the [Kinference getting started
guide](https://kinference.ai/docs/getting-started/) for more.

## CRDs

Kinference is primarily configured through CRDs. See the [CRD reference
docs](https://kinference.ai/docs/reference/crds/) for more.

| CRD | Description |
|-----|-------------|
| `InferenceWorkerSet` | A group of vLLM workers, the models they serve, and those models' aliases. |
| `InferenceProvider` | A destination outside the cluster. |
| `InferencePool` | The destinations a route may reach, and the policy that chooses among them. |
| `InferencePolicy` | The rules that match requests and select an endpoint. |

## kinfctl

This repo also includes `kinfctl`, a CLI that makes it easy for you (or your
agents) to validate policies before sending them to the server. See [the kinfctl
reference](https://kinference.ai/docs/reference/kinfctl/) for more.

Each [release](https://github.com/Kinference-AI/kinference/releases) attaches
`kinfctl` binaries for macOS on Apple Silicon and for Linux on x86_64 and arm64.
The installer picks the binary for your machine from the newest release, checks
its checksum and puts it in `~/.kinference/bin`:

```sh
curl -fsSL https://raw.githubusercontent.com/Kinference-AI/kinference/main/install.sh | sh
```

Set `KINFCTL_VERSION` to install a given release, and `KINFCTL_INSTALL_DIR` to
install somewhere else.

To build the CLI from source, run `just install-cli`.

## Production readiness

While we run Kinference ourselves, Kinference is currently alpha software and
hasn't seen sustained production exposure. Run it at your own risk.

## Documentation

- [Getting started](https://kinference.ai/docs/getting-started/): How to install Kinference on a cluster.
- [Architecture](ARCHITECTURE.md): Overall project architecture.
- [Request flow](docs/request-flow.md): How requests flow through the system as a whole.
- [Local development](docs/local-development.md): How to build, install, and run locally.
- [Contributing](CONTRIBUTING.md): How to contribute to the project.

## Community

Please use [GitHub
discussions](https://github.com/Kinference-AI/kinference/discussions)!

You can also follow Buoyant for news and updates on
[LinkedIn](https://www.linkedin.com/company/buoyantio),
[X](https://x.com/buoyantio), [Bluesky](https://bsky.app/profile/buoyant.io),
and
[YouTube](https://www.youtube.com/c/buoyantio).

## Copyright and license

Kinference is copyright 2026 Buoyant, Inc.

Kinference is licensed under the Apache License, Version 2.0. See [LICENSE](LICENSE) for the full text.

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/kinference-by-buoyant-dark.svg">
    <img alt="[K]inference by Buoyant" src="docs/assets/kinference-by-buoyant-light.svg" width="280">
  </picture>
</p>

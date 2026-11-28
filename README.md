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

Kinference ("kay-inference", optionally written as [K]inference) is an inference
_control plane_ for Kubernetes and [vLLM](http://vllm.ai).

Kinference is designed to to help build scalable, reliable _inference platforms_
on Kubernetes. At its core, it provides a single OpenAI- and
Anthropic-compatible endpoint that you can expose to your users. Behind the
scenes, it handles inference-specific routing, load balancing, prompt
classification, and declaractive inference policies, giving you full control and
visibility into everything happening in your inference platform.

Kinference is model agnostic and GPU agnostic--it supports whatever vLLM
supports.

Kinference is brought to you by [Buoyant](https://buoyant.io/). We've been
building production-grade Kubernetes infrastructure like
[Linkerd](https://linkerd.io/) for over a decade. Kinference applies that same
rigour and expertise to the world of LLM inference serving.

## What you can do with [K]inference

- **Get more out of your GPUs.** Kinference does inference request load
  balancing based on KV cache data, which minimizes latency and improves
  utilization--often dramatically. (See benchmarks below.)
- **Get full platform metrics.** Kinference publishes time-to-first-token
  (TTFT), inter-token latency (ITL), and total latency for every request, by
  model, tenant, and quality-of-service (QoS) class, and ships with a Grafana
  dashboard.
- **Burst to the cloud.** Kinference allows you to send requests to providers if
  your GPU pool is saturated.
- **Run coding agents on your own hardware.** Point them at Kinference's
  endpoint and the rest is taken care of.
- **Route by prompt, tenant, or anything else.** Kinference's declarative
  policies let you describe exactly how inference requests get handled in your
  system.

## Feature status

| Capability | Description | Status |
|------------|--------------|--------|
| KV-cache-aware load balancing | Sends each request to the worker with the lowest predicted TTFT, based on what each worker has cached and how busy it is. | Available |
| Inference policies | `InferencePolicy` rules match requests by model, tenant, QoS class, and token counts, then narrow and rank the endpoints. | Available |
| Model aliases / Virtual models | User-facing names for models or groups of models, e.g. `coding`. | Available |
| External providers | Fall back from local workers to a provider outside the cluster. | Available |
| OpenAI and Anthropic APIs | Chat completions and Messages requests both work. | Available |
| Inference metrics | Prometheus metrics for TTFT, ITL, request duration, and token counts, by model, tenant, and QoS class. | Available |
| Offline policy checks | `kinfctl check` catches policy mistakes without a cluster. | Available |
| Token rate limiting | Per-tenant token limits. | In development |
| Semantic classifiers | Tags that a policy can match, like prompt complexity or personally identifiable information (PII). | In development |
| Multiple replicas | More than 1 Kinference replica behind the gateway. | In development |

## Benchmarks

Through intelligent load balancing, Kinference can provide dramatically better
inference performance vs a Kubernetes Service. For example, our recent
benchmarks showed:

| Result | Workload | Kubernetes Service | Kinference |
|--------|----------|--------------------|------------|
| **95% lower** median TTFT | Shared prefix, light load | 6.88 s | 0.31 s |
| **65% lower** median TTFT | Multi-turn, light load | 1.70 s | 0.59 s |
| **7.4× higher** peak goodput | Shared prefix, under load | 14.0 req/min | 103.0 req/min |
| **3.5× higher** peak goodput | Multi-turn, under load | 23.8 req/min | 82.7 req/min |
| **No added latency** at the median | No shared prefix, light load | 6.92 s | 6.83 s |

See the full [Kinference benchmark
write-up](https://www.buoyant.io/blog/distributed-inference-benchmarks-kinference-vs-plain-kubernetes).

## Architecture

<p align="center">
  <img alt="Kinference architecture" src="docs/assets/kinference-overview.svg" width="100%">
</p>

Kinference currently uses NVIDIA's
[dynamo-kv-router](https://github.com/ai-dynamo/dynamo) crate to handle cache
events. [ARCHITECTURE.md](ARCHITECTURE.md) is the map of the code, and
[docs/request-flow.md](docs/request-flow.md) follows one request step by step.

## Example policy

This `InferencePolicy` keeps requests on your local GPU pool while it has
capacity, then bursts to a provider.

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

See the [Kinference policy doc](https://kinference.ai/docs/reference/policy/)
for more.

## Quick start

You'll need a Kubernetes cluster, `kubectl`, and Helm.

```sh
GWAPI_VERSION=1.5.1
kubectl apply --server-side --force-conflicts -f https://github.com/kubernetes-sigs/gateway-api/releases/download/v$GWAPI_VERSION/standard-install.yaml

helm upgrade -i gateway-crds oci://ghcr.io/buoyantio/charts/gateway-crds --devel
helm upgrade -i gateway oci://ghcr.io/buoyantio/charts/gateway --devel --wait

helm upgrade -i kinference-crds oci://cr.kinference.ai/kinference-ai/charts/kinference-crds --devel
helm upgrade -i kinference oci://cr.kinference.ai/kinference-ai/charts/kinference \
  --set extension.enabled=true \
  --devel --wait
```

See the [Kinference getting started
guide](https://kinference.ai/docs/getting-started/) for more.

## CRDs

Kinference is primarily configured through CRDs. See the [CRD reference
docs](https://kinference.ai/docs/reference/crds/) describe each one.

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

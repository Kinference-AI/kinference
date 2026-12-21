set shell := ["bash", "-eo", "pipefail", "-c"]

IMAGE_REPO := "kinference"
IMAGE_TAG := "latest"
IMAGE := IMAGE_REPO + ":" + IMAGE_TAG
# Baked into both binaries' `--version`.
KINFERENCE_VERSION := IMAGE_TAG

default: list

list:
    @just --list

# point git at .githooks, whose prepare-commit-msg hook signs off every commit
[group('setup')]
setup:
    git config core.hooksPath .githooks

[group('check')]
check-fmt:
    cargo fmt --all -- --check

[group('check')]
clippy:
    cargo clippy --all-targets -- -D warnings

[group('check')]
lint-chart:
    helm lint charts/kinference-crds charts/kinference
    helm template charts/kinference-crds > /dev/null
    helm template charts/kinference > /dev/null
    helm template charts/kinference -f tests/e2e/values.yaml > /dev/null
    # Each of these values fails the render.
    for set in gatewayd.enabled=true config.gateway.enabled=true \
        'config.gateway.gateways[0].name=x' config.data_plane.inbound_port=8080 \
        config.policy.enabled=false config.kubernetes.enabled=false \
        dataPlane.inboundPort=80 dataPlane.inboundPort=9002 \
        config.body_max_request_kb=64 config.body_max_total_kb=1024 \
        config.metrics.tenant_labels=all config.tokenize.local.warmup=false \
        'dataPlane.tenantLabels={acme,all}' 'dataPlane.tenantLabels={a\,b}' \
        dataPlane.tenantLabels=some; do \
        if helm template charts/kinference --set "$set" > /dev/null 2>&1; then \
            echo "the render accepted $set" >&2; exit 1; \
        fi; \
    done
    # gatewayd gets each pick setting as a flag.
    args=$(helm template charts/kinference \
        --set 'dataPlane.tenantLabels={acme,globex}' \
        --set dataPlane.tokenizerWarmup=false \
        --set dataPlane.bodyMaxRequestKb=64 \
        --set dataPlane.bodyMaxTotalKb=1048576 \
        --set dataPlane.renderPoolMaxIdlePerHost=0 \
        --set dataPlane.inboundPort=9090 \
        --set config.observation_ttl_secs=900 \
        --set tokenizers.configMap=tokenizers); \
    for flag in --listen-addr=0.0.0.0:9090 \
        --body-max-request-kb=64 --body-max-total-kb=1048576 \
        --tokenizer-warmup=false --tenant-labels=acme,globex \
        --observation-ttl-secs=900 --render-pool-max-idle-per-host=0 \
        --tokenizer-mount-dir=/etc/tokenizers; do \
        if ! grep -qxF -- "            - $flag" <<< "$args"; then \
            echo "the render lacks $flag" >&2; exit 1; \
        fi; \
    done

[group('check')]
lint: check-fmt clippy lint-chart

[group('test')]
test-unit:
    cargo test

# unit tests for the automated review workflow under .github/ai-review
[group('test')]
test-ai-review:
    cd .github/ai-review && python3 -m unittest discover -s tests

[group('build')]
image:
    docker build --build-arg KINFERENCE_VERSION={{KINFERENCE_VERSION}} -t {{IMAGE}} .

# install `kinfctl`, the InferencePolicy checker, into ~/.cargo/bin
[group('build')]
install-cli:
    cargo install --path crates/kinfctl --locked

# `--target` is always passed so the binary lands at the same path even for
# the host target.

# build `kinfctl` for one target into target/cli/kinfctl-<version>-<os>-<arch> (+ .sha256)
[group('build')]
cli-bin target="":
    #!/usr/bin/env bash
    set -euo pipefail
    target='{{target}}'
    target=${target:-$(rustc -vV | sed -n 's/^host: //p')}
    KINFERENCE_VERSION='{{KINFERENCE_VERSION}}' \
        cargo build --release --locked -p kinfctl --target "$target"
    case $target in
      aarch64-apple-darwin)      os_arch=darwin-arm64 ;;
      x86_64-apple-darwin)       os_arch=darwin-amd64 ;;
      x86_64-unknown-linux-gnu)  os_arch=linux-amd64 ;;
      aarch64-unknown-linux-gnu) os_arch=linux-arm64 ;;
      *) echo "cli-bin: no asset name for target $target" >&2; exit 1 ;;
    esac
    mkdir -p target/cli
    asset="kinfctl-{{KINFERENCE_VERSION}}-$os_arch"
    cp "target/$target/release/kinfctl" "target/cli/$asset"
    (cd target/cli && shasum -a 256 "$asset" > "$asset.sha256")
    echo "target/cli/$asset"

CLUSTER := "kinference-smoke"

# build the image, create a kind cluster and install both charts, with one gatewayd
[group('e2e')]
up: image
    kind create cluster --name {{CLUSTER}}
    kind load docker-image {{IMAGE}} --name {{CLUSTER}}
    helm install kinference-crds charts/kinference-crds --kube-context kind-{{CLUSTER}}
    helm install kinference charts/kinference --kube-context kind-{{CLUSTER}} \
        -f tests/e2e/values.yaml \
        --set image.repository={{IMAGE_REPO}} --set image.tag={{IMAGE_TAG}}
    kubectl --context kind-{{CLUSTER}} wait --for=condition=available deployment/kinference --timeout=180s
    kubectl --context kind-{{CLUSTER}} wait --for=condition=available deployment/kinference-gatewayd --timeout=180s

# deploy a CPU dummy-weights vLLM and check discovery, KV ingest, CRD status and a request through gatewayd
[group('e2e')]
test-smoke:
    kubectl --context kind-{{CLUSTER}} apply -f tests/e2e/manifests
    KIND_CONTEXT=kind-{{CLUSTER}} tests/e2e/smoke.sh

[group('e2e')]
down:
    kind delete cluster --name {{CLUSTER}}

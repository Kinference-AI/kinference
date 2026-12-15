#!/usr/bin/env bash
# Smoke checks against a cluster prepared by `just up` and the manifests in
# tests/e2e/manifests, with a real vLLM on CPU as the worker.
set -euo pipefail

CTX="${KIND_CONTEXT:-kind-kinference-smoke}"
K="kubectl --context $CTX"

poll() { # poll <seconds> <description> <command...>
  local deadline=$(( $(date +%s) + $1 )); shift
  local what=$1; shift
  until "$@" >/dev/null 2>&1; do
    if (( $(date +%s) > deadline )); then
      echo "✗ timed out waiting for: $what" >&2
      return 1
    fi
    sleep 2
  done
  echo "✓ $what"
}

# `rollout status` tracks the current generation, unlike `wait`.
$K rollout status deployment/dummy-vllm --timeout=420s

$K port-forward svc/kinference 19001:9001 >/dev/null 2>&1 &
PF1=$!
$K port-forward svc/dummy-vllm 18000:8000 >/dev/null 2>&1 &
PF2=$!
PF3=
PF4=
trap 'kill $PF1 $PF2 $PF3 $PF4 2>/dev/null || true' EXIT
poll 30 "kinference port-forward up" curl -sf localhost:19001/readyz
poll 60 "dummy-vllm serving" bash -c 'curl -sf localhost:18000/v1/models | grep -q SmolLM2'

poll 120 "worker discovered (readyz reports a ready endpoint)" \
  bash -c 'curl -s localhost:19001/readyz | grep -q "with ready endpoints: 1"'

# vLLM only publishes full 128-token blocks on CPU; this is ~7 of them.
echo "sending one long completion to trigger KV events..."
PROMPT=$(printf 'The quick brown fox jumps over the lazy dog near the riverbank at dawn. %.0s' {1..60})
curl -sf localhost:18000/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d "{\"model\":\"HuggingFaceTB/SmolLM2-135M-Instruct\",\"max_tokens\":8,
       \"messages\":[{\"role\":\"user\",\"content\":\"$PROMPT\"}]}" \
  > /dev/null
echo "✓ completion request served"

# Kinference gets the token ids of a Messages body from this route.
curl -sf localhost:18000/v1/messages/render \
  -H 'Content-Type: application/json' \
  -d '{"model":"HuggingFaceTB/SmolLM2-135M-Instruct","max_tokens":8,
       "messages":[{"role":"user","content":"hi"}]}' \
  | grep -Eq '"token_ids": *\[ *[0-9]' \
  || { echo "✗ /v1/messages/render returned no token ids" >&2; exit 1; }
echo "✓ /v1/messages/render returns token ids"

# The index gauge refreshes on a throttled ~10s radix-tree dump.
poll 120 "KV events ingested (kinference_index_blocks > 0)" \
  bash -c 'curl -s localhost:19001/metrics | grep -E "^kinference_index_blocks [1-9]"'

ACCEPTED=$($K get inferenceworkersets.kinference.buoyant.io dummy \
  -o jsonpath='{.status.conditions[?(@.type=="Accepted")].status}')
[[ "$ACCEPTED" == "True" ]] || { echo "✗ workerset dummy not Accepted: '$ACCEPTED'" >&2; exit 1; }
echo "✓ workerset Accepted=True"

# The request path needs neither the Gateway API CRDs nor gateway-cp.
CRDS=$($K get crd -o name)
if grep -q 'gateway\.networking\.k8s\.io' <<<"$CRDS"; then
  echo "✗ the cluster has Gateway API CRDs" >&2; exit 1
fi
echo "✓ no Gateway API CRDs"

$K rollout status deployment/kinference-gatewayd --timeout=120s
$K port-forward svc/kinference-gatewayd 18080:8080 >/dev/null 2>&1 &
PF3=$!

$K port-forward svc/kinference-gatewayd 19002:9002 >/dev/null 2>&1 &
PF4=$!

# gatewayd's count of the picks that chose a destination.
ok_picks() {
  curl -sf localhost:19002/metrics \
    | awk '/^kinference_picks_total\{api="chat_completions",outcome="ok"\} /{n=$2} END{print n+0}'
}
via_gatewayd() {
  curl -sf localhost:18080/v1/chat/completions \
    -H 'Content-Type: application/json' \
    -d '{"model":"HuggingFaceTB/SmolLM2-135M-Instruct","max_tokens":8,
         "messages":[{"role":"user","content":"hi"}]}' \
    | grep -q '"choices"'
}
# gatewayd starts its router at the first pick settings.
poll 60 "gatewayd serves the pick's families" \
  bash -c 'curl -sf localhost:19002/metrics \
    | grep -qF "kinference_picks_total{api=\"chat_completions\",outcome=\"ok\"} "'
BEFORE=$(ok_picks)
# gatewayd answers 404 until the pool's route arrives.
poll 60 "chat completion served through gatewayd" via_gatewayd
AFTER=$(ok_picks)
(( AFTER == BEFORE + 1 )) \
  || { echo "✗ gatewayd's ok picks went from $BEFORE to $AFTER, expected one more" >&2; exit 1; }
echo "✓ gatewayd's kinference_picks_total rose by one"

# No worker set serves `smoke-provider`, so the policy sends the request to
# the provider `vllm`, and gatewayd dials the provider's baseURL.
via_provider() {
  curl -sf localhost:18080/v1/chat/completions \
    -H 'Content-Type: application/json' \
    -d '{"model":"smoke-provider","max_tokens":8,
         "messages":[{"role":"user","content":"hi"}]}' \
    | grep -q '"choices"'
}
poll 60 "chat completion served by the provider through gatewayd" via_provider

# The status writer runs every 10 seconds.
provider_condition_is() { # provider_condition_is <name> <type> <field> <value>
  local got
  got=$($K get inferenceproviders.kinference.buoyant.io "$1" \
    -o jsonpath="{.status.conditions[?(@.type==\"$2\")].$3}")
  [[ "$got" == "$4" ]]
}
poll 60 "provider vllm has ResolvedRefs=Unknown" \
  provider_condition_is vllm ResolvedRefs status Unknown
poll 60 "provider bad has Accepted=False" \
  provider_condition_is bad Accepted status False
poll 10 "provider bad has the reason InvalidBackend" \
  provider_condition_is bad Accepted reason InvalidBackend

if curl -sf localhost:19001/metrics | grep -q '^kinference_picks_total'; then
  echo "✗ Kinference's /metrics serves kinference_picks_total" >&2; exit 1
fi
echo "✓ Kinference serves no pick family"
PORTS=$($K get svc kinference -o jsonpath='{.spec.ports[*].name}')
[[ "$PORTS" == "admin gateway" ]] \
  || { echo "✗ the kinference Service has the ports '$PORTS', expected 'admin gateway'" >&2; exit 1; }
echo "✓ Kinference opens no port for requests"

echo "smoke: all checks passed"

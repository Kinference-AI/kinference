---
status: accepted
date: 2026-12-07
author: Zahari Dichev
issue: 297
---

# Serve the config stream from Kinference

## Summary

Kinference serves `ConfigStream.Watch`, the stream that gatewayd takes
all of its config from. Kinference fills the stream from a new section
of the config file and from the snapshot. A gatewayd that points at
Kinference then runs without `gateway-cp`.

## Why

The combined gateway has one control plane, and that control plane is
Kinference. An operator who runs gatewayd today also has to run
`gateway-cp` and write the Gateway API objects that `gateway-cp` reads.

## Today

- Only `gateway-cp` serves `ConfigStream`. `gateway-cp` lives in
  `BuoyantIO/gateway` and builds the stream from Gateway API objects.
- The controller writes one `BackendBinding` for each `InferencePool`,
  and `gateway-cp` resolves the binding.
- Kinference reads no Secret and no `GatewayBackend`. A comment in
  `charts/kinference/templates/rbac.yaml` says that Kinference never
  holds a vendor credential.
- `crates/gateway-cp-proto` generates the server side of the stream,
  and nothing in this repository uses it.

## Proposal

### A new crate, `kinference-configstream`

The crate imports `kinference-policy`, `kinference-fleet`,
`gateway-cp-proto` and `gateway-state`. The server crate starts the
crate's server. The crate has three modules.

- `snapshot` holds the resources of one gateway and computes the
  difference between two snapshots. The module is a port of
  `snapshot.rs` and `diff.rs` from `gateway-cp`, with their tests. The
  resource keys come from `gateway-state`, as in `gateway-cp`.
- `translate` is a pure function from the config section, the
  snapshot, the workers and the gateway objects to one snapshot for
  each configured gateway.
- `server` holds the `Watch` handler and the publisher task. The
  module is a port of `server.rs` from `gateway-cp`, with its tests.

### The stream

The publisher builds every snapshot again on each change of the
snapshot, of a worker registry or of a gateway object. `gateway-cp`
builds every snapshot again on each watch event. The server follows
`gateway-cp` in every other rule.

- The publisher sends the difference from the previous snapshot as one
  update, on one broadcast channel for each gateway.
- A connecting data plane subscribes to that channel before it reads
  the current snapshot. The data plane then receives the snapshot of
  the gateway that its `Hello` names, as one update with
  `sync_complete`.
- The server closes a stream that falls behind the channel, with
  `data_loss`. gatewayd reconnects and takes a full sync.
- A data plane whose `Hello` names a gateway outside the config
  receives an empty update with `sync_complete`.
- The stream is cleartext, and `Watch` answers any client that sends a
  `Hello`.

gatewayd removes every resource that the first sync omits. `gateway-cp`
therefore stays unready until its watches have listed. For the same
reason, `Watch` sends nothing until the controller has listed the
snapshot's resources and the gateway objects, and discovery has listed
the workers of every pool.

### What the stream holds

| Source | Resource on the stream |
|---|---|
| Config: a gateway and a listener port | A bind |
| Config: a listener's name, hostname and certificate | A listener |
| Config: the pool of a listener | One route for the hostname, with the selector extension and every backend of the pool |
| Config: the selector settings | One extension of class `kinference_selector` |
| A worker set of the pool | A backend with one endpoint for each registered worker |
| A provider of the pool | A dialable backend, from the provider's `GatewayBackend` |
| A Secret that a listener or a `GatewayBackend` names | A secret, with only the referenced keys |

A route matches the three API calls that the picker supports:
`/v1/chat/completions`, `/v1/messages` and
`/v1/messages/count_tokens`. A request for any other path gets no
route.

The selector in `crates/gateway-extension-impls/src/kinference.rs`
determines three details.

- An endpoint has the address and the port of the worker's
  `score_addr`, because the selector matches a pick by address and
  port.
- A dialable backend has the namespace and the name of the
  `GatewayBackend` as its key.
- Every backend reference of a route names the listener's pool as its
  origin, with kind `InferencePool`.

### The gateway section of the config

```json
"gateway": {
  "enabled": false,
  "listen": "0.0.0.0:8443",
  "selector": { "service": "kinference.kinference.svc:50051" },
  "secret_namespaces": ["edge", "prod"],
  "gateways": [{
    "name": "edge/llm",
    "listeners": [{
      "name": "https",
      "port": 443,
      "hostname": "llm.example.com",
      "tls": { "certificate_refs": ["edge/llm-cert"] },
      "pool": "prod/chat"
    }]
  }]
}
```

`config` rejects an enabled section unless `policy.enabled` and
`kubernetes.enabled` are both set. The chart fills `listen` and
`selector.service` from the chart's Service.

### `GatewayBackend` objects and Secrets

The controller reads `GatewayBackend` objects and Secrets through
`api::ApiServer`, only when the section is enabled. Kinference then
holds vendor credentials. The comment in `rbac.yaml` says the opposite
today.

- The controller watches Secrets only in the namespaces under
  `secret_namespaces`. The chart renders one Role for each of those
  namespaces.
- A `GatewayBackend` names Secrets in its own namespace only, as in
  `gateway-cp`.
- Secret bytes stay out of the snapshot, because the admin API serves
  the snapshot.

`kinference-policy` gains the `GatewayBackend` type, and a store for
`GatewayBackend` objects and Secrets. `resolve` does not change.

This design keeps the `GatewayBackend`, and the gateway's CRD chart
keeps installing the `GatewayBackend` CRD. The design of the config
surface decides whether a provider's URL, TLS settings and credential
move onto the `InferenceProvider`.

### Limits

- The design assumes one replica of Kinference, as the selector
  already does.
- gatewayd fails a request whose pick names an endpoint that gatewayd
  does not list yet.
- The stream has no acknowledgement. gatewayd reconnects when it
  rejects an update, and Kinference sees only the reconnect.
- Kinference reads the config file once, so a change of a listener
  needs a restart.
- The stream holds Secret bytes in cleartext and verifies no client
  identity, as in `gateway-cp`.
- A gatewayd with a `--client-id` outside the config receives an empty
  sync and removes every resource that it held.
- This repository builds no image and no chart for gatewayd.

### Invariants

- The gateway crates: `kinference-configstream` depends on
  `gateway-cp-proto` and `gateway-state`. No other Kinference crate
  depends on a gateway crate, and no gateway crate depends on a
  Kinference crate.
- Import direction: the new crate imports the fleet and
  `kinference-policy`. Only the server crate imports the new crate.
- Who talks to the API server: only the controller does. The
  controller gains read access to Secrets and `GatewayBackend`
  objects.
- Who writes: the change adds no write to the API server.
- Purity: `resolve` and the picker do not change, and `tonic` stays in
  the `server` module.

## Alternatives considered

**Declare provider backends in the config file.** Kinference would
need no access to the Secrets API. An operator would declare a
provider in two places, and a rotated credential would need a restart
of Kinference.

**Keep only the latest snapshot of each gateway.** Each stream would
compute its own difference from the snapshot that it last sent, as
Linkerd's policy controller does. The server would then never close a
slow stream. The alternative is new code, and the port already runs in
`gateway-cp`.

**Put the server in the controller.** The stream needs no API server.
A crate of its own limits the dependency on the gateway crates to one
place.

**Build each snapshot on a timer.** The status and binding writers
read the snapshot every 10 seconds. With that timer, the picker would
return a new worker up to 10 seconds before gatewayd lists the worker's
endpoint. gatewayd would fail each request that the picker sent to
that worker.

## Prior art

Sources read on 2026-12-07.

**Buoyant gateway**, `BuoyantIO/gateway` at `5163023`,
`crates/gateway-cp/src/{watch,server,diff,translator}.rs`. `gateway-cp`
runs a full pass on every watch event and queues one difference for
each gateway. `gateway-cp` closes a lagging stream, reflects every
Secret in the cluster, and sends only the referenced keys. Kinference
ports the snapshot, the difference and the server. Kinference limits
the Secret watch to listed namespaces.

**Linkerd**, `linkerd/linkerd2`,
`policy-controller/k8s/index/src/outbound/index.rs` and
`controller/api/destination/endpoint_translator.go`. The policy
controller keeps only the latest policy of each target, so a slow
stream skips to the latest value. The destination controller queues
updates and closes a stream whose queue overflows, as `gateway-cp`
does. Kinference takes the queue, because the queue comes with the
port of `gateway-cp`'s server.

**Istio**, `istio/istio`, `pilot/pkg/xds/discovery.go` and
`pilot/pkg/xds/sds.go`. istiod pushes after 100 ms without a new
event. istiod sends a private key only to a proxy with a verified
identity. Kinference takes neither the wait nor the identity check for
now, because the stream keeps the semantics of `gateway-cp`.

**Envoy Gateway**, `envoyproxy/gateway`,
`charts/gateway-helm/templates/envoy-gateway-rbac.yaml`. With a list of
watched namespaces, the chart renders one Role for each namespace
instead of a ClusterRole rule for Secrets. Kinference's chart renders
one Role for each namespace under `secret_namespaces`.

## Operator-visible changes

- New: the `gateway` section of the config and its chart values, off
  by default. The Service gains the stream's port only when the
  section is enabled.
- New RBAC, only when the section is enabled: read access to
  `gatewaybackends.gateway.linkerd.io`, and to Secrets in each listed
  namespace.
- The operator starts gatewayd with `--control-plane` set to the new
  port and `--client-id` set to a gateway name from the section.

## Compatibility and rollout

With the section disabled, Kinference behaves as before. The proto and
gatewayd do not change. The controller keeps writing `BackendBinding`
objects, so one gatewayd can stay on `gateway-cp` while another
gatewayd moves to Kinference.

The operator enables the section, upgrades the Kinference chart, and
then deploys a gatewayd with `--control-plane` set to Kinference. The
operator removes `gateway-cp` and the Gateway API objects only after
the last gatewayd has moved. The operator keeps the gateway's CRD chart
installed for as long as a provider names a `GatewayBackend`. For a
rollback, the operator points gatewayd back at `gateway-cp` and
disables the section.

## Break-down

- Serve an empty config stream. Done: with `gateway.enabled`, a
  gatewayd that names a configured gateway logs that the sync is
  complete and answers ready on `/healthz/ready`. With the section
  disabled, Kinference opens no new port.
- Send binds and listeners from the config. `config` rejects a
  listener with `tls`. Done: gatewayd opens each configured listener
  port.
- Send worker sets, the selector extension and routes. Done: a request
  for a configured hostname reaches a worker of the listener's pool. A
  change to a worker set reaches gatewayd without a reconnect of the
  stream.
- Send certificate Secrets. `config` accepts a listener with `tls`.
  Done: gatewayd terminates TLS on a listener that names a Secret.
- Send providers as dialable backends. Done: a request for a provider's
  model reaches the provider with the credential of its
  `GatewayBackend`.

## Open questions

None. The stream keeps the semantics of `gateway-cp`, and the design of
the config surface covers the `GatewayBackend`.

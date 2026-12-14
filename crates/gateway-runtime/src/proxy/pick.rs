//! The pick for a route that references an inference pool. `PoolSelector`
//! is the route's selecting instance. It asks the router of this process
//! for a destination, and it tells the router how the response went.
//!
//! A pick that chose a destination ends with exactly one of the final
//! report and the abort. `Drop` aborts a pick that no hook ended.

mod messages;
mod usage;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use gateway_config::extension::FailureMode;
use gateway_state::{ActiveHttpRoute, ActiveInferencePoolRef, PickSettings};
use http::uri::PathAndQuery;
use http::{HeaderMap, StatusCode, Uri};
use kinference_policy::{ApiCall, PoolRef};
use kinference_router::observations::{FinalTokenReport, Qos};
use kinference_router::service::{
    AbortKind, AbortReason, KinferenceService, PickArgs, PickResult, ProviderPick,
};

use crate::extension::{
    Action, BodyMode, BodySource, Cx, Declarations, Error, Extension, Held, Instance,
    LocalResponse, ResponseEnd, ResponseMode, Selected, Selection, Target, async_trait,
};
use crate::gateway::ProxyCtx;
use crate::pick::Picks;

/// Why a route with a pool reference cannot pick.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Unavailable {
    /// The store holds no pool under the key that the route names.
    PoolUnresolved,
    /// The pick settings have not arrived, or the router did not start.
    RouterNotStarted,
}

fn settings(ctx: &ProxyCtx) -> Option<Arc<PickSettings>> {
    ctx.store.fleet().pick_settings.borrow().clone()
}

/// The selecting instance of one request on a route that references `pool`.
pub(super) fn instance(
    ctx: &ProxyCtx,
    pool: &ActiveInferencePoolRef,
) -> Result<Instance, Unavailable> {
    let resolved = pool.pool.as_ref().ok_or(Unavailable::PoolUnresolved)?;
    let settings = settings(ctx).ok_or(Unavailable::RouterNotStarted)?;
    let router = ctx.picks.router().ok_or(Unavailable::RouterNotStarted)?;
    Ok(Instance {
        decl: Declarations {
            request_body: BodyMode::Buffer,
            response: ResponseMode::Tap,
            selects_targets: true,
        },
        failure_mode: FailureMode::Closed,
        ext: Box::new(PoolSelector {
            router: Arc::clone(router),
            pool: PoolRef {
                namespace: pool.key.namespace.clone(),
                name: pool.key.name.clone(),
                resource_version: resolved.resource_version.clone(),
            },
            tenant_header: settings.tenant_header.clone(),
            hold: Hold {
                picks: Arc::clone(&ctx.picks),
                bytes: 0,
                max_total: settings.body_max_total_bytes,
            },
            tenant: String::new(),
            client_request_id: None,
            api_call: ApiCall::ChatCompletions,
            response_id: 0,
            dispatched_at: None,
            upstream_status: 0,
            ttft_reported: false,
            provider: false,
            events: None,
            itl: usage::Itl::default(),
            capture: usage::Capture::default(),
        }),
    })
}

/// The largest request body that `route` buffers, when the route has a
/// pool reference and the pick settings have arrived.
pub(super) fn body_cap(ctx: &ProxyCtx, route: &ActiveHttpRoute) -> Option<u64> {
    route.inference_pool.as_ref()?;
    Some(settings(ctx)?.body_max_request_bytes)
}

/// One request's share of the bytes that [`Picks`] counts.
struct Hold {
    picks: Arc<Picks>,
    bytes: u64,
    max_total: u64,
}

impl Hold {
    /// Count `bytes` more. False when the held bodies of all requests
    /// together now pass the total.
    fn add(&mut self, bytes: u64) -> bool {
        self.bytes += bytes;
        self.picks.hold(bytes) <= self.max_total
    }

    fn release(&mut self) {
        self.picks.release(std::mem::take(&mut self.bytes));
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        self.release();
    }
}

struct PoolSelector {
    router: Arc<KinferenceService>,
    pool: PoolRef,
    tenant_header: Option<String>,
    hold: Hold,
    tenant: String,
    client_request_id: Option<String>,
    api_call: ApiCall,
    /// 0 until a pick chose a destination, and again once the pick ended.
    response_id: u64,
    dispatched_at: Option<Instant>,
    upstream_status: u16,
    ttft_reported: bool,
    /// The router cannot see a provider fail. A 5xx that the gateway
    /// answered for a provider pick therefore aborts as
    /// `BackendUnresolved`.
    provider: bool,
    /// Set when a Messages response is an event stream.
    events: Option<messages::Events>,
    itl: usage::Itl,
    capture: usage::Capture,
}

impl PoolSelector {
    /// Reports the pick's first token once. Later calls do nothing.
    fn report_first(&mut self, now: Instant, upstream_status: u16) {
        if std::mem::replace(&mut self.ttft_reported, true) {
            return;
        }
        let ttft = self
            .dispatched_at
            .map_or(Duration::ZERO, |t| now.duration_since(t));
        self.router
            .first_token(self.response_id, ttft, upstream_status);
    }

    fn abort(&mut self, kind: AbortKind, detail: &str) {
        let response_id = std::mem::take(&mut self.response_id);
        if response_id != 0 {
            self.router.abort(response_id, AbortReason { kind, detail });
        }
    }
}

#[async_trait]
impl Extension for PoolSelector {
    async fn on_request_start(
        &mut self,
        head: &mut http::request::Parts,
        _cx: &mut Cx,
    ) -> Result<Action, Error> {
        let header = |name: &str| head.headers.get(name).and_then(|v| v.to_str().ok());
        self.tenant = self
            .tenant_header
            .as_deref()
            .and_then(header)
            .unwrap_or_default()
            .to_owned();
        self.client_request_id = header("x-request-id").map(str::to_owned);
        self.api_call = api_call_of(head.uri.path());
        Ok(Action::Continue)
    }

    async fn on_request_body(
        &mut self,
        chunk: Bytes,
        _end_of_stream: bool,
        _cx: &mut Cx,
    ) -> Result<Action, Error> {
        if self.hold.add(chunk.len() as u64) {
            return Ok(Action::Continue);
        }
        Ok(Action::Respond(local(
            StatusCode::SERVICE_UNAVAILABLE,
            "the buffered request bodies exceed the limit",
        )))
    }

    async fn select(
        &mut self,
        head: &mut http::request::Parts,
        held: Held<'_>,
        cx: &mut Cx,
    ) -> Result<Selected, Error> {
        let Held::Buffered(body) = held else {
            return Err("the pick needs the buffered request body".into());
        };
        let result = self
            .router
            .pick(PickArgs {
                body,
                client_request_id: self.client_request_id.as_deref(),
                qos: Qos::Interactive,
                api_call: self.api_call,
                pool: Some(&self.pool),
                tenant: &self.tenant,
            })
            .await;

        let (target, body) = match result {
            PickResult::NoWorkers { model } => {
                return Ok(respond(
                    StatusCode::SERVICE_UNAVAILABLE,
                    &format!("no workers serve model `{model}`"),
                ));
            }
            PickResult::BadRequest { reason, .. } => {
                return Ok(respond(StatusCode::BAD_REQUEST, &reason));
            }
            PickResult::PolicyRejected { reason, .. } => {
                return Ok(respond(StatusCode::FORBIDDEN, &reason));
            }
            PickResult::Worker {
                endpoint,
                response_id,
                body,
                ..
            } => {
                self.response_id = response_id;
                let body = body.map_or(BodySource::Original, |b| BodySource::Replace(b.into()));
                (worker_target(&endpoint, cx)?, body)
            }
            PickResult::Provider {
                pick,
                response_id,
                body,
            } => {
                self.response_id = response_id;
                self.provider = true;
                // A rewrite that fails leaves a head that the gateway
                // never dispatches, because the failed selection fails
                // the request.
                dispatch_on(head, pick.path.as_deref().unwrap_or_default())?;
                (provider_target(&pick), BodySource::Replace(body.into()))
            }
        };
        self.dispatched_at = Some(Instant::now());
        tracing::debug!(response_id = self.response_id, ?target, "dispatching pick");
        Ok(Selected::Target(Selection { target, body }))
    }

    fn on_response_start(&mut self, head: &mut http::response::Parts, _cx: &mut Cx) {
        // The upstream has taken the request body by now.
        self.hold.release();
        self.upstream_status = head.status.as_u16();
        if self.api_call == ApiCall::Messages && is_event_stream(&head.headers) {
            self.events = Some(messages::Events::default());
        }
    }

    fn on_response_body(&mut self, chunk: Bytes, _end_of_stream: bool, _cx: &mut Cx) {
        if self.response_id == 0 || chunk.is_empty() {
            return;
        }
        let now = Instant::now();
        match self.api_call {
            ApiCall::ChatCompletions => {
                self.report_first(now, self.upstream_status);
                self.itl.record(now);
                self.capture.feed(&chunk);
            }
            ApiCall::Messages => {
                // A response that is one JSON document has no delta
                // event, so its first token is the end of the response.
                let Some(events) = self.events.as_mut() else {
                    self.capture.feed(&chunk);
                    return;
                };
                let fed = events.feed(&chunk);
                if fed.error {
                    self.report_first(now, 500);
                }
                if fed.tokens > 0 {
                    self.report_first(now, self.upstream_status);
                }
                for _ in 0..fed.tokens {
                    self.itl.record(now);
                }
            }
            // A token-count response holds no tokens and no usage.
            ApiCall::MessagesCountTokens => {}
        }
    }

    fn on_response_end(&mut self, end: &ResponseEnd, _cx: &mut Cx) {
        self.hold.release();
        if self.response_id == 0 {
            return;
        }
        if !end.upstream {
            // Only a 5xx that the gateway answered blames the provider.
            // A body limit or an idle client is not the provider's fault.
            if self.provider && end.status.is_server_error() {
                let detail = format!("dispatch failed; the client was answered {}", end.status);
                self.abort(AbortKind::BackendUnresolved, &detail);
            } else {
                self.abort(AbortKind::NotDispatched, "");
            }
            return;
        }

        if self.api_call != ApiCall::ChatCompletions {
            self.report_first(Instant::now(), self.upstream_status);
        }
        let response_id = std::mem::take(&mut self.response_id);
        let usage = match (self.api_call, &self.events) {
            (ApiCall::MessagesCountTokens, _) => return,
            (ApiCall::Messages, Some(events)) => events.usage(),
            (ApiCall::Messages, None) => self.capture.messages_usage(),
            (ApiCall::ChatCompletions, _) => self.capture.usage(),
        };
        let counts = self.itl.counts();
        if usage.is_empty() && counts.is_empty() {
            return;
        }
        self.router.final_token(
            response_id,
            &FinalTokenReport {
                model: usage.model,
                prompt_tokens: clamp_u32(usage.prompt_tokens.unwrap_or(0)),
                completion_tokens: clamp_u32(usage.completion_tokens.unwrap_or(0)),
                cached_tokens: usage.cached_tokens.map(clamp_u32),
                itl_bucket_layout: if counts.is_empty() {
                    0
                } else {
                    usage::ITL_LAYOUT
                },
                itl_bucket_counts: counts,
            },
        );
    }
}

impl Drop for PoolSelector {
    fn drop(&mut self) {
        // The client left while the gateway dialed the destination.
        self.abort(AbortKind::NotDispatched, "");
    }
}

/// The worker at `endpoint`, as an address of the route's backend that
/// lists it.
fn worker_target(endpoint: &str, cx: &Cx) -> Result<Target, Error> {
    let addr: SocketAddr = endpoint
        .parse()
        .map_err(|_| format!("worker endpoint `{endpoint}` is not ip:port"))?;
    let backend = cx
        .targets()
        .backends()
        .iter()
        .find(|tb| {
            tb.endpoints()
                .iter()
                .any(|e| e.address == addr.ip() && e.port == addr.port())
        })
        .ok_or_else(|| format!("the pick chose {addr}, which no backend of the route lists"))?;
    Ok(Target::Endpoint {
        backend: backend.name().to_owned(),
        addr,
    })
}

/// The provider's backend, under the key that the control plane registers
/// it with. The host checks that the route lists the key.
fn provider_target(pick: &ProviderPick) -> Target {
    let key = &pick.backend_ref;
    let name = if key.namespace.is_empty() {
        key.name.clone()
    } else {
        format!("{}/{}", key.namespace, key.name)
    };
    Target::Backend { name }
}

/// Replace the path and the query of the request with `path`. An empty
/// `path` keeps the client's request line. The backend's own path prefix
/// still goes ahead of `path` at dispatch.
fn dispatch_on(head: &mut http::request::Parts, path: &str) -> Result<(), Error> {
    if path.is_empty() {
        return Ok(());
    }
    if !path.starts_with('/') {
        return Err(format!("provider path `{path}` does not start with '/'").into());
    }
    let parsed = path
        .parse::<PathAndQuery>()
        .map_err(|e| format!("provider path `{path}` is not a valid request target: {e}"))?;
    let mut uri = head.uri.clone().into_parts();
    uri.path_and_query = Some(parsed);
    head.uri = Uri::from_parts(uri)
        .map_err(|e| format!("provider path `{path}` cannot replace the request line: {e}"))?;
    Ok(())
}

/// The API call that the path of the client's request names.
fn api_call_of(path: &str) -> ApiCall {
    if path.ends_with("/v1/messages/count_tokens") {
        ApiCall::MessagesCountTokens
    } else if path.ends_with("/v1/messages") {
        ApiCall::Messages
    } else {
        ApiCall::ChatCompletions
    }
}

fn is_event_stream(headers: &HeaderMap) -> bool {
    headers
        .get(http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("text/event-stream"))
}

fn clamp_u32(n: u64) -> u32 {
    u32::try_from(n).unwrap_or(u32::MAX)
}

fn local(status: StatusCode, reason: &str) -> LocalResponse {
    LocalResponse {
        status,
        headers: HeaderMap::new(),
        body: Bytes::from(reason.to_owned()),
    }
}

fn respond(status: StatusCode, reason: &str) -> Selected {
    Selected::Respond(local(status, reason))
}

#[cfg(test)]
mod tests;

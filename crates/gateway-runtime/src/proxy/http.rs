//! HTTP connection acceptance and request forwarding.
//!
//! `handle_connection` wraps the accepted socket in
//! `hyper_util::rt::TokioIo`, hands it to `auto::Builder`, and lets
//! hyper select the HTTP/1.1 or HTTP/2 codec by peeking the HTTP/2
//! connection preface. From the request handler's point of view the
//! version is invisible.
//!
//! A request to an API path runs the pool's pick, which is one
//! `Extension` instance, and dials the worker or the provider that
//! the pick chose. Any other path gets a 404.

use std::borrow::Cow;
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::Arc;
use std::task::Poll;
use std::time::Instant;

use bytes::Bytes;
use gateway_config::backend::BackendProtocol;
use gateway_config::extension::FailureMode;
use gateway_state::{ActiveBackendAuth, ActiveBackendTls, ActiveProvider, ProviderKey, Store};
use http::{Request, Response, StatusCode, Uri};
use http_body_util::{BodyExt, Full, combinators::UnsyncBoxBody};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::{TokioExecutor, TokioIo};
use hyper_util::server::conn::auto;

use crate::drain;
use crate::extension::{Action, BodyMode, Cx, Held, Instance, LocalResponse, Selected, Target};
use crate::gateway::ProxyCtx;
use crate::metrics::Reason;
use crate::proxy::access::{Access, RequestOutcome};
use crate::proxy::body::{BoxError, HeldBody, UpstreamBody, apply_body_source};
use crate::proxy::gate;
use crate::proxy::oauth2::{TokenCaches, TokenFailure};
use crate::proxy::originate::{TlsClient, TlsClients};
use crate::proxy::pick;
use crate::proxy::tap;

/// Response body handed back to hyper. `Unsync` because the response
/// phase carries per-request extension instances, which are `Send`
/// but not `Sync` — they are never touched from two threads at once.
pub(super) type ResponseBody = UnsyncBoxBody<Bytes, BoxError>;

/// Process-wide HTTP client used to dial upstreams. Wraps
/// `hyper_util::client::legacy::Client` — internally it owns a
/// connection pool that is shared across every cloned handle.
///
/// Process-wide upstream HTTP client. Holds one HTTP/1.1 client and
/// one HTTP/2-only client for everything dialed in the clear;
/// `forward()` selects between them by the backend's
/// `BackendProtocol`. The H2 client over a plaintext connector
/// speaks h2c (prior-knowledge) — that's how we reach a plaintext
/// gRPC backend.
///
/// A provider that originates TLS is dialed by a client of its own
/// instead (`originate`), because the client config is that
/// provider's and so is the pool of connections made with it. There
/// the wire version is not selected at all: ALPN decides it.
///
/// TODO: replace these two hyper legacy clients
#[derive(Clone)]
pub struct HttpClient {
    h1: hyper_util::client::legacy::Client<HttpConnector, UpstreamBody>,
    h2: hyper_util::client::legacy::Client<HttpConnector, UpstreamBody>,
    tls: Arc<TlsClients>,
    /// The access token each provider authenticating with `OAuth2` is
    /// currently sending, and what it takes to fetch the next one.
    tokens: Arc<TokenCaches>,
}

impl HttpClient {
    /// Pick the client + outgoing wire version for a backend protocol.
    fn select(
        &self,
        protocol: BackendProtocol,
    ) -> (
        &hyper_util::client::legacy::Client<HttpConnector, UpstreamBody>,
        http::Version,
    ) {
        match protocol {
            BackendProtocol::Http1 => (&self.h1, http::Version::HTTP_11),
            BackendProtocol::Http2 => (&self.h2, http::Version::HTTP_2),
        }
    }
}

impl Default for HttpClient {
    fn default() -> Self {
        let h1 = hyper_util::client::legacy::Client::builder(TokioExecutor::new())
            .build_http::<UpstreamBody>();
        let h2 = hyper_util::client::legacy::Client::builder(TokioExecutor::new())
            .http2_only(true)
            .build_http::<UpstreamBody>();
        Self {
            h1,
            h2,
            tls: Arc::new(TlsClients::default()),
            tokens: Arc::new(TokenCaches::default()),
        }
    }
}

impl std::fmt::Debug for HttpClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpClient").finish_non_exhaustive()
    }
}

/// Where one request goes on the wire: the worker or the provider
/// that the pick chose.
struct Destination {
    /// The authority dialed: `ip:port` for a worker, `host:port` for
    /// a provider, where the host is resolved at dial time. Also the
    /// `endpoint` field of the access log.
    authority: String,
    /// `Some` for a provider, which answers for its own origin, with
    /// its own path prefix and, when configured, its own TLS. `None`
    /// for a worker.
    dialable: Option<Dialable>,
    protocol: BackendProtocol,
}

impl Destination {
    /// A worker at `addr`, over HTTP/1.
    fn at_addr(addr: SocketAddr) -> Self {
        Self {
            authority: addr.to_string(),
            dialable: None,
            protocol: BackendProtocol::Http1,
        }
    }

    fn at_provider(provider: &ActiveProvider) -> Self {
        Self {
            authority: format!("{}:{}", provider.host, provider.port),
            dialable: Some(Dialable {
                provider: provider.key.clone(),
                revision: provider.revision,
                path_prefix: provider.path_prefix.clone(),
                tls: provider.tls.clone(),
                auth: provider.auth.clone(),
            }),
            protocol: BackendProtocol::Http1,
        }
    }

    /// Joined ahead of the request path. `None` for a worker, which
    /// gets the path untouched.
    fn path_prefix(&self) -> Option<&str> {
        self.dialable
            .as_ref()
            .and_then(|d| d.path_prefix.as_deref())
    }

    /// A destination reached over TLS: the cache identity of its
    /// client (provider and revision) and the settings the client is
    /// built from.
    fn tls(&self) -> Option<(&ProviderKey, u64, &ActiveBackendTls)> {
        let dialable = self.dialable.as_ref()?;
        Some((
            &dialable.provider,
            dialable.revision,
            dialable.tls.as_deref()?,
        ))
    }

    /// The credential this destination authenticates with, and the
    /// provider that a token is cached under. `None` for a
    /// destination that authenticates with nothing.
    fn auth(&self) -> Option<(&ProviderKey, &ActiveBackendAuth)> {
        let dialable = self.dialable.as_ref()?;
        Some((&dialable.provider, dialable.auth.as_deref()?))
    }
}

/// The half of a destination that a provider fills.
struct Dialable {
    /// What the upstream client is cached under.
    provider: ProviderKey,
    /// The applied version of the provider, which says whether a
    /// cached client is still the right one.
    revision: u64,
    path_prefix: Option<String>,
    /// `Some` originates TLS with these settings.
    tls: Option<Arc<ActiveBackendTls>>,
    /// `Some` authenticates to the provider with this credential.
    auth: Option<Arc<ActiveBackendAuth>>,
}

// =================== connection + request handlers ===================

/// Handle one accepted downstream connection.
///
/// `auto::Builder::serve_connection_with_upgrades` peeks the first
/// bytes for the HTTP/2 preface and wires the H2 codec on match,
/// otherwise HTTP/1.1, so the gateway itself never has to
/// distinguish H1 from H2C.
pub(crate) async fn handle_connection<I>(
    ctx: ProxyCtx,
    stream: I,
    peer: SocketAddr,
    drain: drain::Watch,
) where
    I: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    tracing::debug!(bind = %ctx.bind_key, %peer, "connection accepted");

    let io = TokioIo::new(stream);
    let svc = service_fn(move |req: Request<Incoming>| {
        let ctx = ctx.clone();
        async move {
            let resp = serve_request(ctx, peer, req).await;
            Ok::<_, Infallible>(resp)
        }
    });

    let builder = auto::Builder::new(TokioExecutor::new());
    let conn = builder.serve_connection_with_upgrades(io, svc);
    let mut conn = std::pin::pin!(conn);

    // Serve until the client closes — or the drain fires (process
    // shutdown merged with this bind's teardown), in which case tell
    // the peer to go away (`Connection: close` on HTTP/1, GOAWAY on
    // HTTP/2), keep driving in-flight work to completion, and only
    // then release the drain barrier (the handle held below).
    //
    // Hand-rolled poll instead of `select!`: polling the auto
    // connection from multiple await points trips rustc's
    // "implementation of `From` is not general enough" false positive
    // on its error conversions. hyper-util has this exact future
    // internally (its graceful-shutdown watcher) but keeps it private.
    let mut signaled = std::pin::pin!(drain.signaled());
    let mut release = None;
    let result = std::future::poll_fn(|cx| {
        if release.is_none()
            && let Poll::Ready(shutdown) = signaled.as_mut().poll(cx)
        {
            conn.as_mut().graceful_shutdown();
            release = Some(shutdown);
        }
        conn.as_mut().poll(cx)
    })
    .await;
    drop(release);
    if let Err(e) = result {
        tracing::debug!(%peer, error = %e, "http connection terminated");
    }
}

/// Top-level per-request handler. Every response passes through
/// here, so the [`Access`] record sees served and synthesized
/// traffic alike.
async fn serve_request(
    ctx: ProxyCtx,
    peer: SocketAddr,
    req: Request<Incoming>,
) -> Response<ResponseBody> {
    let access = Access::begin(Arc::clone(&ctx.metrics), peer, &req);
    let (resp, outcome) = serve_request_inner(&ctx, req).await;
    access.finish(outcome, resp)
}

/// Runs the pick for a request to an API path and forwards the
/// request to the picked destination. Returns the response
/// (upstream's or a synthesized error) plus the [`RequestOutcome`]
/// describing how it went.
async fn serve_request_inner(
    ctx: &ProxyCtx,
    req: Request<Incoming>,
) -> (Response<ResponseBody>, RequestOutcome) {
    if !pick::API_PATHS.contains(&req.uri().path()) {
        return (
            synthesize_status(StatusCode::NOT_FOUND),
            RequestOutcome::short_circuit(Reason::NoRoute),
        );
    }
    let Some(selector) = pick::instance(ctx) else {
        return (
            synthesize_status(StatusCode::SERVICE_UNAVAILABLE),
            RequestOutcome::short_circuit(Reason::NoPool),
        );
    };
    let mut instances = vec![selector];
    let mut cx = Cx::new();

    let (mut parts, body) = req.into_parts();
    let phase = run_request_hooks(&mut instances, &mut parts, &mut cx).await;
    if let Some(early) = phase_response(phase, &mut instances, &mut cx) {
        return early;
    }
    serve_selected(ctx, parts, body, instances, cx).await
}

/// The request hooks' verdict as an early response, `None` when the
/// request continues.
fn phase_response(
    phase: RequestPhase,
    instances: &mut [Instance],
    cx: &mut Cx,
) -> Option<(Response<ResponseBody>, RequestOutcome)> {
    let (resp, reason) = match phase {
        RequestPhase::Continue => return None,
        RequestPhase::Respond(resp) => (local_response(resp), Reason::Ok),
        RequestPhase::Failed => (
            synthesize_status(StatusCode::INTERNAL_SERVER_ERROR),
            Reason::Internal,
        ),
    };
    Some(short_circuit(
        instances,
        cx,
        resp,
        RequestOutcome::short_circuit(reason),
    ))
}

/// Answer without ever reaching an upstream response, firing the
/// terminal hook on instances that were already built. An instance that
/// reserved something on the request — a limiter's budget — settles
/// it here exactly as it would on a served response.
fn short_circuit(
    instances: &mut [Instance],
    cx: &mut Cx,
    resp: Response<ResponseBody>,
    outcome: RequestOutcome,
) -> (Response<ResponseBody>, RequestOutcome) {
    tap::end_without_response(instances, cx, resp.status());
    (resp, outcome)
}

/// The body settles first, the selector picks the destination, and
/// the request dials whatever the selector picked.
async fn serve_selected(
    ctx: &ProxyCtx,
    mut parts: http::request::Parts,
    body: Incoming,
    mut instances: Vec<Instance>,
    mut cx: Cx,
) -> (Response<ResponseBody>, RequestOutcome) {
    let cap = ctx.picks.body_max_request_bytes;
    let held_body = match settle_body(&mut instances, &parts, body, &mut cx, cap).await {
        Ok(held) => held,
        Err(halt) => {
            let (resp, outcome) = halt_response(halt);
            return short_circuit(&mut instances, &mut cx, resp, outcome);
        }
    };

    let held = match &held_body {
        HeldBody::Buffered(buf) => Held::Buffered(buf),
        HeldBody::Untouched(_) => Held::Untouched,
        HeldBody::Nothing => Held::Nothing,
    };
    let selector = instances
        .iter_mut()
        .find(|m| m.decl.selects_targets)
        .expect("the pick selects");
    let selection = match selector.ext.select(&mut parts, held, &mut cx).await {
        Ok(Selected::Target(selection)) => selection,
        // The selector answering directly is a served request.
        Ok(Selected::Respond(resp)) => {
            return short_circuit(
                &mut instances,
                &mut cx,
                local_response(resp),
                RequestOutcome::short_circuit(Reason::Ok),
            );
        }
        Err(e) => {
            tracing::warn!(error = %e, "selector failed");
            return short_circuit(
                &mut instances,
                &mut cx,
                synthesize_status(StatusCode::INTERNAL_SERVER_ERROR),
                RequestOutcome::short_circuit(Reason::Internal),
            );
        }
    };

    let Some(dest) = destination_of(&selection.target, &ctx.store) else {
        return short_circuit(
            &mut instances,
            &mut cx,
            synthesize_status(StatusCode::INTERNAL_SERVER_ERROR),
            RequestOutcome::short_circuit(Reason::BackendUnresolved),
        );
    };

    let upstream_body = match apply_body_source(selection.body, &mut parts, held_body) {
        Ok(body) => body,
        Err(e) => {
            tracing::warn!(error = %e, "selector body source cannot be honored");
            return short_circuit(
                &mut instances,
                &mut cx,
                synthesize_status(StatusCode::INTERNAL_SERVER_ERROR),
                RequestOutcome::short_circuit(Reason::Internal),
            );
        }
    };
    let req = Request::from_parts(parts, upstream_body);

    let (upstream, reason, dial_ms) = forward(&ctx.http_client, req, &dest).await;
    let outcome = RequestOutcome {
        reason,
        endpoint: Some(dest.authority),
        dial_ms,
    };
    finish_response(instances, cx, upstream, outcome)
}

/// Settle the request body ahead of selection. Buffer retains it for
/// the selector; Stream delivered it unretained (the selector
/// supplies the forwarded body); None never reads it, so the client's
/// stream stays whole. `cap` is the largest body in bytes.
async fn settle_body(
    instances: &mut [Instance],
    parts: &http::request::Parts,
    body: Incoming,
    cx: &mut Cx,
    cap: u64,
) -> Result<HeldBody, gate::Halt> {
    let mode = instances
        .iter()
        .map(|m| m.decl.request_body)
        .max()
        .unwrap_or_default();
    let drain_mode = match mode {
        BodyMode::None => return Ok(HeldBody::Untouched(body)),
        BodyMode::Buffer => gate::DrainMode::RetainForSelection,
        BodyMode::Stream => gate::DrainMode::DeliverOnly,
    };
    match gate::run(instances, parts, body, cx, drain_mode, cap).await {
        gate::GateOutcome::Drained => Ok(match mode {
            BodyMode::Buffer => HeldBody::Buffered(cx.take_request_buffer().unwrap_or_default()),
            _ => HeldBody::Nothing,
        }),
        gate::GateOutcome::Halt(halt) => Err(halt),
    }
}

/// Where a selected target goes. `None` when the store holds no
/// provider under the target's key, which a pool change between the
/// selection and the dial causes.
fn destination_of(target: &Target, store: &Store) -> Option<Destination> {
    match target {
        Target::Worker { addr } => Some(Destination::at_addr(*addr)),
        Target::Provider { namespace, name } => {
            let key = ProviderKey::new(namespace.clone(), name.clone());
            let Some(provider) = store.read().provider(&key) else {
                tracing::debug!(provider = %key, "selected provider is not in the store");
                return None;
            };
            Some(Destination::at_provider(&provider))
        }
    }
}

/// Response hooks run in reverse order. Hop-by-hop stripping runs
/// after, so an extension can't keep a hop-by-hop header alive.
fn finish_response(
    mut instances: Vec<Instance>,
    mut cx: Cx,
    upstream: Response<ResponseBody>,
    outcome: RequestOutcome,
) -> (Response<ResponseBody>, RequestOutcome) {
    let (mut parts, body) = upstream.into_parts();
    for instance in instances.iter_mut().rev() {
        instance.ext.on_response_start(&mut parts, &mut cx);
    }
    strip_hop_by_hop_headers(&mut parts.headers);

    // The response phase owns what the request phase borrowed.
    let body = if tap::wants_response_phase(&instances) {
        // `Ok` here means the headers came from an upstream; anything
        // else (`DialFailure`, `Internal`) is a response synthesized
        // after dispatch, streaming through the same wrapper.
        let upstream = matches!(outcome.reason, Reason::Ok);
        tap::tap(body, instances, cx, parts.status, upstream)
    } else {
        body
    };
    (Response::from_parts(parts, body), outcome)
}

/// Status + metrics reason for a body phase that ended the request.
fn halt_response(halt: gate::Halt) -> (Response<ResponseBody>, RequestOutcome) {
    let (resp, reason) = match halt {
        // An extension answering mid-body is a served request.
        gate::Halt::Respond(resp) => (local_response(*resp), Reason::Ok),
        gate::Halt::Failed => (
            synthesize_status(StatusCode::INTERNAL_SERVER_ERROR),
            Reason::Internal,
        ),
        gate::Halt::TooLarge => (
            synthesize_status(StatusCode::PAYLOAD_TOO_LARGE),
            Reason::BodyTooLarge,
        ),
        gate::Halt::TimedOut => (
            synthesize_status(StatusCode::REQUEST_TIMEOUT),
            Reason::BodyTimeout,
        ),
    };
    (resp, RequestOutcome::short_circuit(reason))
}

/// What the request-side hooks decided for this request.
enum RequestPhase {
    Continue,
    Respond(LocalResponse),
    Failed,
}

/// Run the request-side hooks in order.
async fn run_request_hooks(
    instances: &mut [Instance],
    parts: &mut http::request::Parts,
    cx: &mut Cx,
) -> RequestPhase {
    for instance in instances.iter_mut() {
        match instance.ext.on_request_start(parts, cx).await {
            Ok(Action::Continue) => {}
            Ok(Action::Respond(resp)) => return RequestPhase::Respond(resp),
            // Open swallows the error and moves on; Closed fails the
            // request.
            Err(e) if instance.failure_mode == FailureMode::Open => {
                tracing::warn!(error = %e, "request hook failed; failureMode Open continues");
            }
            Err(e) => {
                tracing::warn!(error = %e, "request hook failed");
                return RequestPhase::Failed;
            }
        }
    }
    RequestPhase::Continue
}

/// Turn an extension's [`LocalResponse`] into the wire response.
/// Headers land verbatim — nothing is injected.
fn local_response(resp: LocalResponse) -> Response<ResponseBody> {
    let body = Full::new(resp.body)
        .map_err(|never: Infallible| match never {})
        .boxed_unsync();
    let mut out = Response::new(body);
    *out.status_mut() = resp.status;
    *out.headers_mut() = resp.headers;
    out
}

pub(super) fn host_from_request<B>(req: &Request<B>) -> Option<&str> {
    if let Some(auth) = req.uri().authority() {
        return Some(auth.as_str());
    }
    req.headers()
        .get(http::header::HOST)
        .and_then(|v| v.to_str().ok())
}

// =================== header hygiene ===================

/// Standard hop-by-hop headers (RFC 7230 §6.1) that an intermediary
/// must not forward across a proxy hop.
const HOP_BY_HOP: [&str; 8] = [
    "keep-alive",
    "proxy-connection",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

/// Remove hop-by-hop headers before forwarding across the proxy hop:
/// the standard set above, every header named in a `Connection`
/// header value, and `Connection` itself. Applied to both the
/// upstream request and the downstream response.
fn strip_hop_by_hop_headers(headers: &mut http::HeaderMap) {
    // Headers named inside a `Connection` value are also hop-by-hop.
    let connection_named: Vec<http::HeaderName> = headers
        .get_all(http::header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .filter_map(|tok| http::HeaderName::try_from(tok.trim()).ok())
        .collect();

    headers.remove(http::header::CONNECTION);
    for name in &HOP_BY_HOP {
        headers.remove(*name);
    }
    for name in connection_named {
        headers.remove(name);
    }
}

// =================== upstream forward ===================

/// The path sent upstream: a provider's prefix joined ahead of the
/// request's path and query. Trailing slashes on the prefix are
/// dropped and the request path supplies the separator, so `/v1` and
/// `/v1/` both send `/chat` to `/v1/chat` and `/` to `/v1/`. A prefix
/// that is only slashes contributes nothing, and a worker, which has
/// no prefix, gets the path untouched.
fn upstream_path<'a>(prefix: Option<&str>, path_and_query: &'a str) -> Cow<'a, str> {
    let prefix = prefix.map_or("", |p| p.trim_end_matches('/'));
    if prefix.is_empty() {
        return Cow::Borrowed(path_and_query);
    }
    Cow::Owned(format!("{prefix}{path_and_query}"))
}

/// The client one destination is reached through, and what that
/// choice settles about the request.
enum Upstream<'a> {
    /// A process-wide plaintext client, with the wire version the
    /// backend's protocol names.
    Plaintext(
        &'a hyper_util::client::legacy::Client<HttpConnector, UpstreamBody>,
        http::Version,
    ),
    /// One provider's TLS client. Boxed only because it is
    /// far bigger than a borrowed one; the pool it dials through is
    /// shared with every clone.
    Tls(Box<TlsClient>),
}

impl Upstream<'_> {
    fn scheme(&self) -> http::uri::Scheme {
        match self {
            Self::Plaintext(..) => http::uri::Scheme::HTTP,
            Self::Tls(_) => http::uri::Scheme::HTTPS,
        }
    }

    /// The version the request is handed to the client with — which
    /// is not always the one that goes on the wire. Over TLS it is
    /// HTTP/1.1 whatever ALPN settles on: hyper will send an
    /// HTTP/1.1 request over an h2 connection it negotiated, but
    /// refuses an HTTP/2 request over an H1 one.
    fn version(&self) -> http::Version {
        match self {
            Self::Plaintext(_, version) => *version,
            Self::Tls(_) => http::Version::HTTP_11,
        }
    }

    async fn send(
        self,
        req: Request<UpstreamBody>,
    ) -> Result<Response<Incoming>, hyper_util::client::legacy::Error> {
        match self {
            Self::Plaintext(client, _) => client.request(req).await,
            Self::Tls(client) => client.request(req).await,
        }
    }
}

/// An error with its cause chain flattened onto one log line.
fn error_chain(err: &dyn std::error::Error) -> String {
    let mut out = err.to_string();
    let mut source = err.source();
    while let Some(cause) = source {
        out.push_str(": ");
        out.push_str(&cause.to_string());
        source = cause.source();
    }
    out
}

/// Put the provider's credential on the request, if it has one.
///
/// The last thing done to a request before it is dialed, and done by
/// replacing whatever was under the credential's header name. A
/// client may have sent a credential of its own, so inserting rather
/// than appending is what makes the provider see exactly the
/// configured one. The value is marked sensitive, so it stays out of
/// debug output and out of the H2 header index.
///
/// # Errors
/// The reason the request must not be forwarded. A credential that
/// the gateway does not have fails the request here rather than
/// reaching the provider unauthenticated. Both failures are logged at
/// debug, because they are per-request and the access log carries the
/// reason.
async fn attach_credential(
    client: &HttpClient,
    req: &mut Request<UpstreamBody>,
    dest: &Destination,
) -> Result<(), Reason> {
    let Some((provider, auth)) = dest.auth() else {
        return Ok(());
    };
    let (name, value) = match auth {
        ActiveBackendAuth::ApiKey(api_key) => {
            let Some(value) = api_key.value.clone() else {
                // The secret has not arrived, names no such data key,
                // or holds something no header can carry.
                tracing::debug!(
                    secret = %api_key.secret,
                    "provider credential is unresolved; not forwarding unauthenticated"
                );
                return Err(Reason::CredentialUnresolved);
            };
            (api_key.header.clone(), value)
        }
        ActiveBackendAuth::OAuth2(oauth) => {
            // The cached token, or a fetch. This is the one place the
            // request path waits on the gateway's own call, and only
            // when there is no token it could send instead; it is
            // before the dial, so the wait is not counted in the dial
            // time.
            match client.tokens.header(provider, oauth).await {
                Ok(value) => (http::header::AUTHORIZATION, value),
                Err(failure) => {
                    tracing::debug!(
                        %provider,
                        "no access token for provider; not forwarding unauthenticated"
                    );
                    return Err(match failure {
                        TokenFailure::Unresolved => Reason::CredentialUnresolved,
                        TokenFailure::Unavailable => Reason::TokenUnavailable,
                    });
                }
            }
        }
    };
    req.headers_mut().insert(name, value);
    Ok(())
}

/// Rewrite `req` for `dest` (scheme, authority, path, and the `Host`
/// that a provider is addressed by), strip hop-by-hop headers, and
/// forward via the client that reaches this destination. The dial is
/// timed either way. A failure such as a refused connection, an
/// untrusted chain or a name the certificate does not cover answers
/// 502.
async fn forward(
    client: &HttpClient,
    mut req: Request<UpstreamBody>,
    dest: &Destination,
) -> (Response<ResponseBody>, Reason, Option<f64>) {
    // A provider's TLS client is built on first use. A failure here
    // is a config problem, not an upstream one, so it is not counted
    // as a dial failure. The cache logged it once.
    let upstream = if let Some((provider, revision, tls)) = dest.tls() {
        match client.tls.client_for(provider, revision, tls) {
            Ok(tls_client) => Upstream::Tls(Box::new(tls_client)),
            Err(_) => {
                return (
                    synthesize_status(StatusCode::INTERNAL_SERVER_ERROR),
                    Reason::BackendUnresolved,
                    None,
                );
            }
        }
    } else {
        let (plaintext, version) = client.select(dest.protocol);
        Upstream::Plaintext(plaintext, version)
    };

    let pq = req
        .uri()
        .path_and_query()
        .map_or("/", http::uri::PathAndQuery::as_str);
    let path = upstream_path(dest.path_prefix(), pq);
    let upstream_uri = match Uri::builder()
        .scheme(upstream.scheme())
        .authority(dest.authority.as_str())
        .path_and_query(path.as_ref())
        .build()
    {
        Ok(u) => u,
        Err(e) => {
            tracing::warn!(error = %e, "failed to build upstream uri");
            return (
                synthesize_status(StatusCode::INTERNAL_SERVER_ERROR),
                Reason::Internal,
                None,
            );
        }
    };
    *req.uri_mut() = upstream_uri;
    *req.version_mut() = upstream.version();
    tracing::debug!(uri = %req.uri(), version = ?req.version(), "forwarding upstream");

    // Strip hop-by-hop headers before crossing the proxy hop. This is
    // load-bearing for H2: a stale `Connection` / `Transfer-Encoding`
    // carried from a downstream H1 request is illegal on an H2
    // upstream and would be rejected.
    strip_hop_by_hop_headers(req.headers_mut());

    // A provider answers for itself, not for the host the client
    // addressed, so the client's `Host` does not go upstream.
    // Dropping it lets hyper fill in the one that matches the URI on
    // H1, and on H2 the URI's authority becomes `:authority`.
    if dest.dialable.is_some() {
        req.headers_mut().remove(http::header::HOST);
    }

    // The credential goes on last, so nothing after it reads it.
    if let Err(reason) = attach_credential(client, &mut req, dest).await {
        return (
            synthesize_status(StatusCode::INTERNAL_SERVER_ERROR),
            reason,
            None,
        );
    }

    let dial_start = Instant::now();
    let (upstream_resp, dial_ms) = match upstream.send(req).await {
        Ok(r) => (r, dial_start.elapsed().as_secs_f64() * 1000.0),
        Err(e) => {
            // hyper's own message says only that the connect failed;
            // the reason — refused, timed out, certificate rejected
            // — is down the cause chain.
            tracing::warn!(error = %error_chain(&e), "upstream dial failed");
            // The elapsed time still reaches the log: how long the
            // dial waited before the 502.
            return (
                synthesize_status(StatusCode::BAD_GATEWAY),
                Reason::DialFailure,
                Some(dial_start.elapsed().as_secs_f64() * 1000.0),
            );
        }
    };

    // `finish_response` strips the hop-by-hop headers, after the
    // response hooks saw the raw upstream headers.
    let (parts, body) = upstream_resp.into_parts();
    let boxed: ResponseBody = body.map_err(|e| Box::new(e) as BoxError).boxed_unsync();
    (
        Response::from_parts(parts, boxed),
        Reason::Ok,
        Some(dial_ms),
    )
}

// =================== error → status synthesis ===================

fn synthesize_status(status: StatusCode) -> Response<ResponseBody> {
    let reason = status.canonical_reason().unwrap_or("");
    let body = Full::new(Bytes::from(reason.to_owned()))
        .map_err(|never: Infallible| match never {})
        .boxed_unsync();
    Response::builder()
        .status(status)
        .header(http::header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(body)
        .expect("synthesized response is well-formed")
}

#[cfg(test)]
mod tests {
    use super::*;

    // --- local_response ---

    #[test]
    fn local_response_preserves_parts_verbatim() {
        let mut headers = http::HeaderMap::new();
        headers.insert(
            http::header::LOCATION,
            "https://x.example/".parse().unwrap(),
        );
        let resp = local_response(LocalResponse {
            status: StatusCode::MOVED_PERMANENTLY,
            headers,
            body: Bytes::new(),
        });
        assert_eq!(resp.status(), StatusCode::MOVED_PERMANENTLY);
        // Exactly the extension's headers — nothing injected.
        assert_eq!(resp.headers().len(), 1);
        assert_eq!(
            resp.headers().get(http::header::LOCATION).unwrap(),
            "https://x.example/"
        );
    }

    // --- hop-by-hop header stripping ---

    #[test]
    fn strip_removes_standard_hop_by_hop() {
        let mut h = http::HeaderMap::new();
        h.insert("connection", "keep-alive".parse().unwrap());
        h.insert("keep-alive", "timeout=5".parse().unwrap());
        h.insert("proxy-connection", "keep-alive".parse().unwrap());
        h.insert("proxy-authenticate", "Basic".parse().unwrap());
        h.insert("proxy-authorization", "Basic xyz".parse().unwrap());
        h.insert("te", "trailers".parse().unwrap());
        h.insert("trailer", "x-trace".parse().unwrap());
        h.insert("transfer-encoding", "chunked".parse().unwrap());
        h.insert("upgrade", "h2c".parse().unwrap());
        h.insert("content-type", "text/plain".parse().unwrap());

        strip_hop_by_hop_headers(&mut h);

        for name in [
            "connection",
            "keep-alive",
            "proxy-connection",
            "proxy-authenticate",
            "proxy-authorization",
            "te",
            "trailer",
            "transfer-encoding",
            "upgrade",
        ] {
            assert!(!h.contains_key(name), "{name} should be stripped");
        }
        assert_eq!(h.get("content-type").unwrap(), "text/plain");
    }

    #[test]
    fn strip_removes_connection_named_headers() {
        let mut h = http::HeaderMap::new();
        h.insert("connection", "x-foo, x-bar".parse().unwrap());
        h.insert("x-foo", "1".parse().unwrap());
        h.insert("x-bar", "2".parse().unwrap());
        h.insert("x-keep", "3".parse().unwrap());

        strip_hop_by_hop_headers(&mut h);

        assert!(!h.contains_key("connection"));
        assert!(!h.contains_key("x-foo"));
        assert!(!h.contains_key("x-bar"));
        assert_eq!(h.get("x-keep").unwrap(), "3");
    }

    #[test]
    fn strip_keeps_end_to_end_headers() {
        let mut h = http::HeaderMap::new();
        h.insert("content-type", "application/grpc".parse().unwrap());
        h.insert("x-custom", "v".parse().unwrap());
        h.insert("authorization", "Bearer t".parse().unwrap());

        strip_hop_by_hop_headers(&mut h);

        assert_eq!(h.get("content-type").unwrap(), "application/grpc");
        assert_eq!(h.get("x-custom").unwrap(), "v");
        assert_eq!(h.get("authorization").unwrap(), "Bearer t");
    }

    // --- destinations ---
    // --- pick_backend_ref ---

    /// A store whose one pool lists the provider `infra/vendor`.
    fn store_with_provider(tls: bool) -> Store {
        let store = Store::new();
        store.upsert_inference_pool(gateway_state::InferencePool {
            key: gateway_state::InferencePoolKey::new("infra", "pool"),
            resource_version: "1".into(),
            policy: Arc::new(kinference_policy::compile::CompiledPolicy::serve_as_asked(
                "<implicit>",
            )),
            policy_source: None,
            destinations: vec![gateway_state::Destination::Provider {
                provider: kinference_policy::resolve::ResolvedProvider {
                    name: "vendor".into(),
                    namespace: "infra".into(),
                    uid: None,
                    labels: std::collections::BTreeMap::new(),
                    backend: None,
                    api: kinference_policy::crd::ApiFormat::OpenAI,
                    path: None,
                    models: vec![],
                },
                dial: gateway_state::ProviderDial {
                    host: "api.example.com".into(),
                    port: 8443,
                    path_prefix: Some("/v1".into()),
                    tls: tls.then(|| gateway_config::backend::BackendTls {
                        ca: gateway_config::backend::TrustRoots::System,
                        sni: Some("edge.example.com".into()),
                        alpn: vec![],
                        insecure_skip_verify: false,
                    }),
                    auth: None,
                },
            }],
        });
        store
    }

    fn vendor() -> Target {
        Target::Provider {
            namespace: "infra".into(),
            name: "vendor".into(),
        }
    }

    #[test]
    fn a_worker_target_dials_its_address_without_a_lookup() {
        let target = Target::Worker {
            addr: "127.0.0.1:8080".parse().unwrap(),
        };
        let dest = destination_of(&target, &Store::new()).unwrap();
        assert_eq!(dest.authority, "127.0.0.1:8080");
        assert_eq!(dest.protocol, BackendProtocol::Http1);
        assert!(dest.dialable.is_none());
    }

    #[test]
    fn a_provider_target_dials_the_providers_own_settings() {
        let dest = destination_of(&vendor(), &store_with_provider(false)).unwrap();
        assert_eq!(dest.authority, "api.example.com:8443");
        assert_eq!(dest.path_prefix(), Some("/v1"));
        assert!(dest.tls().is_none());
        assert!(dest.auth().is_none());
    }

    /// The client of a provider is cached under the provider's key and
    /// the revision that the store stamped.
    #[test]
    fn a_tls_provider_carries_its_key_and_its_revision() {
        let store = store_with_provider(true);
        let key = ProviderKey::new("infra", "vendor");
        let stamped = store.read().provider(&key).unwrap().revision;

        let dest = destination_of(&vendor(), &store).unwrap();
        let (origin, revision, tls) = dest.tls().expect("tls settings");
        assert_eq!(origin, &key);
        assert_eq!(revision, stamped);
        assert_eq!(tls.sni.as_deref(), Some("edge.example.com"));
    }

    #[test]
    fn a_provider_that_the_store_lacks_gives_no_destination() {
        assert!(destination_of(&vendor(), &Store::new()).is_none());
    }

    #[test]
    fn held_mints_original_only_when_something_remains() {
        use crate::extension::Held;
        assert!(Held::Buffered(b"body").forward().is_some());
        assert!(Held::Untouched.forward().is_some());
        assert!(Held::Nothing.forward().is_none());
    }

    #[test]
    fn upstream_path_without_a_prefix_is_untouched() {
        assert_eq!(upstream_path(None, "/chat?a=1"), "/chat?a=1");
        assert_eq!(upstream_path(Some("/"), "/chat"), "/chat");
        assert_eq!(upstream_path(Some("//"), "/chat"), "/chat");
    }

    #[test]
    fn upstream_path_joins_the_prefix() {
        assert_eq!(upstream_path(Some("/v1"), "/chat"), "/v1/chat");
        assert_eq!(upstream_path(Some("/v1"), "/chat?a=1"), "/v1/chat?a=1");
        assert_eq!(upstream_path(Some("/v1/"), "/chat"), "/v1/chat");
        assert_eq!(upstream_path(Some("/v1"), "/"), "/v1/");
    }
}

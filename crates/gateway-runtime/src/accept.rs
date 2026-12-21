use std::net::SocketAddr;

use gateway_config::bind::BindProtocol;
use tokio::net::TcpListener;

use crate::drain;
use crate::gateway::ProxyCtx;
use crate::proxy::http;

/// Per-bind accept task. Opens a `TcpListener` on `addr`, loops on
/// accept, and hands each accepted connection to the HTTP handler. It
/// serves cleartext HTTP only.
///
/// Exits when the task is aborted (typically because the bind was
/// removed or its listening address changed). Aborting only stops new
/// accepts: every accepted connection runs in its own task holding the
/// drain watch (process shutdown merged with this bind's teardown) and
/// closes gracefully when it fires.
pub(crate) async fn run_bind(
    ctx: ProxyCtx,
    addr: SocketAddr,
    protocol: BindProtocol,
    drain: drain::Watch,
) {
    let listener = match TcpListener::bind(addr).await {
        Ok(l) => l,
        Err(e) => {
            tracing::error!(bind = %ctx.bind_key, %addr, error = %e, "failed to bind");
            return;
        }
    };
    let local_addr = listener.local_addr().unwrap_or(addr);
    tracing::info!(bind = %ctx.bind_key, %local_addr, ?protocol, "bind listening");

    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(conn) => conn,
            Err(e) => {
                tracing::warn!(bind = %ctx.bind_key, error = %e, "accept failed");
                continue;
            }
        };
        let ctx = ctx.clone();
        let drain = drain.clone();

        match protocol {
            BindProtocol::Http => {
                tokio::spawn(async move {
                    http::handle_connection(ctx, stream, peer, drain).await;
                });
            }
            BindProtocol::Tls | BindProtocol::Tcp => {
                tracing::warn!(
                    bind = %ctx.bind_key,
                    ?protocol,
                    "bind protocol is not served; dropping connection"
                );
            }
        }
    }
}

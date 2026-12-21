use tokio::net::TcpListener;

use crate::drain;
use crate::gateway::ProxyCtx;
use crate::proxy::http;

/// Accepts on `listener` and hands each connection to the HTTP handler.
/// It serves cleartext HTTP only, and it never returns.
///
/// Dropping the future only stops new accepts: every accepted
/// connection runs in its own task, holds `drain` and closes gracefully
/// when the drain fires.
pub(crate) async fn run(ctx: ProxyCtx, listener: TcpListener, drain: drain::Watch) {
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(conn) => conn,
            Err(e) => {
                tracing::warn!(error = %e, "accept failed");
                continue;
            }
        };
        let ctx = ctx.clone();
        let drain = drain.clone();
        tokio::spawn(async move {
            http::handle_connection(ctx, stream, peer, drain).await;
        });
    }
}

//! Starting a connection the listener took: what it may do is asked of the
//! node's users, which a group's member may not know yet (ADR-063); then it
//! runs as a task of its own.

use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::{OwnedSemaphorePermit, oneshot, watch};

use crate::{frame, response};

use super::tls::Tls;
use super::{Shared, connection, dispatch, stop};

/// What a client is told whose connection a member cannot open, as it does
/// not know whether its group asks for a password.
const NOT_CAUGHT_UP: &str = "ERR this member has not reached its group since it started, so it \
     does not know the group's users; try again, or another member";

/// How long a client that is turned away has to read why and hang up.
pub(super) const TELLING: Duration = Duration::from_secs(1);
/// How much of what it sent is read meanwhile: its first requests.
pub(super) const READ_MEANWHILE: u64 = 64 * 1024;

/// Starts the connection of `client`, its address and its slot; once the
/// node knows its users, when it does not yet. A client that needs TLS and
/// has none is turned away.
pub(super) fn open(
    shared: &Arc<Shared>,
    stream: TcpStream,
    client: (IpAddr, OwnedSemaphorePermit),
    tls: Option<Arc<Tls>>,
) {
    if tls.is_none() && shared.info.clients.require_tls {
        tokio::spawn(refuse_plaintext(stream, client));
    } else if shared.service.users_known() {
        start(shared, stream, client, tls);
    } else {
        tokio::spawn(start_later(Arc::clone(shared), stream, client, tls));
    }
}

/// As [`open`], after the node learned of its users. A client whose
/// connection it cannot open is told so, unless it speaks TLS, and tries
/// again; a server that stops waits for none.
async fn start_later(
    shared: Arc<Shared>,
    mut stream: TcpStream,
    client: (IpAddr, OwnedSemaphorePermit),
    tls: Option<Arc<Tls>>,
) {
    let (told, known) = oneshot::channel();
    shared.service.when_users_known(Box::new(move |known| {
        // The client may be gone.
        let _told = told.send(known.is_ok());
    }));
    let mut closing = Box::pin(shared.stop.clone().closing());
    match stop::until(known, closing.as_mut()).await {
        Some(Ok(true)) => return start(&shared, stream, client, tls),
        Some(_) => {}
        None => return,
    }
    tracing::debug!("client {} refused: the group does not answer", client.0);
    if tls.is_none() {
        refuse(&mut stream, NOT_CAUGHT_UP).await;
    }
}

fn start(
    shared: &Arc<Shared>,
    stream: TcpStream,
    (peer, slot): (IpAddr, OwnedSemaphorePermit),
    tls: Option<Arc<Tls>>,
) {
    // Subscribe before capturing the connection's session so any auth
    // generation bump after `session()` is guaranteed to wake this watcher.
    let auth_watch = shared.auth_watch.clone();
    // The context keeps the connection's slot until the connection
    // ends, so its task holds the connection and nothing else
    // (ADR-039).
    let context = shared.context(peer, slot);
    // Spawn plain and TLS tasks separately so plain TCP futures never pay
    // for `TlsStream` / `TlsConn` state inside a combined enum future.
    if let Some(tls) = tls {
        tokio::spawn(secured(stream, tls, context, auth_watch));
    } else {
        tokio::spawn(connection::run_plain(stream, context, auth_watch));
    }
}

/// Starts a connection after its TLS handshake, which must end within the
/// frame deadline. The connection then runs as a task of its own, which
/// holds nothing of the handshake (ADR-039).
async fn secured(
    stream: TcpStream,
    tls: Arc<Tls>,
    context: dispatch::Context,
    auth_watch: Option<watch::Receiver<u64>>,
) {
    let deadline = context.info.connections.frame_timeout;
    let peer = context.peer;
    match tokio::time::timeout(deadline, tls.acceptor().accept(stream)).await {
        Ok(Ok(stream)) => {
            tokio::spawn(connection::run_tls(stream, context, auth_watch));
        }
        Ok(Err(error)) => tracing::debug!("TLS handshake with {peer} failed: {error}"),
        Err(_) => tracing::debug!("TLS handshake with {peer} timed out"),
    }
}

/// Tells a plaintext client TLS is required, as Elixir does (an error on
/// lane 0, opcode 0 and request 0), and closes its connection, which keeps
/// its `slot` until then.
async fn refuse_plaintext(mut stream: TcpStream, (peer, slot): (IpAddr, OwnedSemaphorePermit)) {
    tracing::debug!("plaintext client {peer} refused: TLS is required");
    refuse(
        &mut stream,
        "ERR TLS required: plaintext connections are not permitted",
    )
    .await;
    drop(slot);
}

/// Tells a client why its connection does not open. What it had sent, up to
/// [`READ_MEANWHILE`], is read and dropped: closed with that unread, the
/// connection would be reset, and the client might not see why.
async fn refuse(stream: &mut TcpStream, text: &str) {
    let Some(out) = refusal(text) else {
        return;
    };
    let told = async {
        stream.write_all(&out).await?;
        stream.shutdown().await?;
        let mut unread = [0_u8; 512];
        let mut sent = stream.take(READ_MEANWHILE);
        while sent.read(&mut unread).await? > 0 {}
        Ok::<_, std::io::Error>(())
    };
    // The connection closes either way.
    let _told = tokio::time::timeout(TELLING, told).await;
}

/// The frame a connection refused before its first request gets: an error
/// on lane 0, opcode 0 and request 0, as Elixir sends it.
pub(super) fn refusal(text: &str) -> Option<Vec<u8>> {
    let header = frame::Header {
        flags: 0,
        lane: 0,
        opcode: 0,
        request_id: 0,
        body_len: 0,
    };
    let mut out = Vec::new();
    let body = response::error(response::STATUS_ERROR, text).ok()?;
    header.encode_response(0, &body, &mut out).ok()?;
    Some(out)
}

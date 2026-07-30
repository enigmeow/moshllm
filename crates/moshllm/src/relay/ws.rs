use crate::auth::verify;
use crate::config::Config;
use crate::relay::devices::DeviceRegistry;
use crate::relay::eventlog::EventLog;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use futures_util::{SinkExt, StreamExt};
use moshllm_proto::{AuthChallenge, Frame, HelloAck};
use std::sync::Arc;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

pub const PROTOCOL_VERSION: u32 = 1;

/// Ceiling on connections mid-handshake (upgraded but not yet authenticated).
/// Each such connection can buffer up to `MAX_INBOUND_MESSAGE_BYTES` before the
/// relay has any reason to trust it, so worst-case pre-auth memory is
/// `MAX_CONCURRENT_HANDSHAKES * MAX_INBOUND_MESSAGE_BYTES` = 4 * 40 MiB = 160 MiB.
/// Single-tenant self-hosted means one gateway and a handful of devices, so 4
/// concurrent handshakes is generous for legitimate use while bounding what an
/// unauthenticated peer can make the relay hold.
const MAX_CONCURRENT_HANDSHAKES: usize = 4;

#[derive(Clone)]
pub struct RelayState {
    pub cfg: Config,
    pub log: Arc<EventLog>,
    pub devices: Arc<DeviceRegistry>,
    /// Bounds concurrent not-yet-authenticated connections. See
    /// `MAX_CONCURRENT_HANDSHAKES`.
    pub handshake_limiter: Arc<Semaphore>,
}

pub async fn serve(
    cfg: Config,
    log: Arc<EventLog>,
    devices: Arc<DeviceRegistry>,
) -> anyhow::Result<()> {
    let bind = cfg.relay_bind;
    let handshake_limiter = Arc::new(Semaphore::new(MAX_CONCURRENT_HANDSHAKES));
    let state = RelayState { cfg, log, devices, handshake_limiter };
    let app = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/link", get(upgrade))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind(bind).await?;
    tracing::info!(%bind, "relay listening");
    axum::serve(listener, app).await?;
    Ok(())
}

/// Cap on inbound WebSocket message/frame size, applied before any auth check.
/// 40 MiB: start_request wraps a full Anthropic request body, and Anthropic's
/// own request ceiling is 32 MB. Headroom covers our JSON envelope. Sizing this
/// to handshake frames instead would be self-defeating: an oversized frame
/// closes the socket, the gateway cannot tell that from a tunnel drop, and it
/// reconnects and resends the same frame forever.
const MAX_INBOUND_MESSAGE_BYTES: usize = 40 << 20;

async fn upgrade(ws: WebSocketUpgrade, State(state): State<RelayState>) -> Response {
    // Acquired here, before the WebSocket upgrade completes, rather than at the
    // top of `session`: a plain HTTP 503 costs less than finishing the upgrade
    // handshake only to close the socket immediately after. `try_acquire_owned`
    // (not `acquire`) so an exhausted limiter rejects immediately instead of
    // queuing callers — queuing would let an attacker accumulate waiters.
    let permit = match state.handshake_limiter.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(_) => {
            tracing::warn!("rejecting /link connection: handshake concurrency limit reached");
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
    };
    ws.max_message_size(MAX_INBOUND_MESSAGE_BYTES)
        .max_frame_size(MAX_INBOUND_MESSAGE_BYTES)
        .on_upgrade(move |socket| async move {
            if let Err(e) = session(socket, state, permit).await {
                tracing::warn!(error = %e, "link session ended");
            }
        })
}

/// Run the handshake, then hand off to the frame loop.
///
/// `handshake_permit` bounds concurrent not-yet-authenticated connections (see
/// `MAX_CONCURRENT_HANDSHAKES`). It is dropped right after `hello_ack` is sent,
/// not held for the session's lifetime: a handful of long-lived authenticated
/// gateway connections must not permanently occupy handshake slots and lock out
/// every later connection attempt.
async fn session(
    socket: WebSocket,
    state: RelayState,
    handshake_permit: OwnedSemaphorePermit,
) -> anyhow::Result<()> {
    let (mut sink, mut stream) = socket.split();

    // 1. Expect `hello`.
    let hello = match next_frame(&mut stream).await? {
        Frame::Hello(h) => h,
        other => anyhow::bail!("expected hello, got {other:?}"),
    };
    if hello.protocol_version != PROTOCOL_VERSION {
        anyhow::bail!(
            "protocol version mismatch: gateway {} relay {}",
            hello.protocol_version,
            PROTOCOL_VERSION
        );
    }

    // 2. Issue the challenge.
    let nonce = verify::new_nonce();
    let server_time = now_rfc3339();
    send(
        &mut sink,
        &Frame::AuthChallenge(AuthChallenge {
            client_id: hello.client_id.clone(),
            nonce: nonce.clone(),
            server_time: server_time.clone(),
        }),
    )
    .await?;

    // 3. Verify the response.
    let resp = match next_frame(&mut stream).await? {
        Frame::AuthResponse(r) => r,
        other => anyhow::bail!("expected auth_response, got {other:?}"),
    };
    if resp.client_id != hello.client_id {
        anyhow::bail!(
            "client_id mismatch: hello claimed {}, auth_response claimed {}",
            hello.client_id,
            resp.client_id
        );
    }
    let Some(pubkey) = state.devices.public_key_for(&resp.client_id) else {
        anyhow::bail!("unknown device {}", resp.client_id);
    };
    let ok = verify::verify_challenge(
        pubkey,
        &resp.signature,
        &nonce,
        &resp.timestamp,
        &resp.client_id,
        PROTOCOL_VERSION,
    );
    if !ok {
        anyhow::bail!("signature verification failed for {}", resp.client_id);
    }
    tracing::info!(client_id = %resp.client_id, "device authenticated");

    // 4. Accept.
    send(
        &mut sink,
        &Frame::HelloAck(HelloAck {
            protocol_version: PROTOCOL_VERSION,
            relay_id: "relay_local".into(),
            server_time,
        }),
    )
    .await?;

    // Authentication succeeded: release the handshake slot before the
    // (potentially long-lived) frame loop takes over.
    drop(handshake_permit);

    crate::relay::registry::run_frame_loop(sink, stream, state, resp.client_id).await
}

async fn next_frame(
    stream: &mut futures_util::stream::SplitStream<WebSocket>,
) -> anyhow::Result<Frame> {
    loop {
        match stream.next().await {
            Some(Ok(Message::Text(t))) => return Ok(serde_json::from_str(&t)?),
            Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => continue,
            Some(Ok(Message::Close(_))) | None => anyhow::bail!("link closed during handshake"),
            Some(Ok(Message::Binary(_))) => anyhow::bail!("binary frames are not used in v0"),
            Some(Err(e)) => return Err(e.into()),
        }
    }
}

pub async fn send(
    sink: &mut futures_util::stream::SplitSink<WebSocket, Message>,
    frame: &Frame,
) -> anyhow::Result<()> {
    sink.send(Message::Text(serde_json::to_string(frame)?)).await?;
    Ok(())
}

pub fn now_rfc3339() -> String {
    time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Exercises the semaphore mechanics `upgrade`/`session` rely on, in
    /// isolation from both. A test through `session` itself needs a live
    /// `WebSocket`, which is unavailable until the in-process harness a later
    /// task builds; this instead proves the limiting logic directly: once
    /// `MAX_CONCURRENT_HANDSHAKES` permits are held, the next `try_acquire`
    /// is rejected rather than queued, and releasing one permit immediately
    /// frees a slot for the next connection -- the same sequence `session`
    /// performs by dropping its permit right after `hello_ack`.
    #[test]
    fn handshake_limiter_rejects_beyond_the_configured_ceiling() {
        let limiter = Arc::new(Semaphore::new(MAX_CONCURRENT_HANDSHAKES));

        let mut permits = Vec::new();
        for _ in 0..MAX_CONCURRENT_HANDSHAKES {
            permits.push(
                limiter.clone().try_acquire_owned().expect("should have a free slot"),
            );
        }

        assert!(
            limiter.clone().try_acquire_owned().is_err(),
            "a 5th concurrent handshake attempt must be rejected immediately, not queued"
        );

        // Releasing one permit -- as `session` does right after `hello_ack` --
        // frees a slot for the next connection.
        drop(permits.pop().unwrap());
        assert!(
            limiter.try_acquire_owned().is_ok(),
            "a released slot must immediately become available again"
        );
    }
}

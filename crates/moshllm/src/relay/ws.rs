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
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, Mutex, OwnedSemaphorePermit, Semaphore};
use tokio::time::timeout;

pub const PROTOCOL_VERSION: u32 = 1;

/// Capacity of the relay-lifetime `out_tx`/`out_rx` channel (see
/// `RelayState::out_tx`). Every `upstream::run` task, for every request, for
/// the life of the process, sends into this one channel -- not per
/// connection -- so it must comfortably outlast a single WebSocket's worth of
/// traffic. 4096 matches the previous per-connection channel's capacity;
/// revisit if v0's single-tenant assumption (one gateway, a handful of
/// concurrent requests) ever changes.
const OUT_CHANNEL_CAPACITY: usize = 4096;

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
    /// The sending half of the relay-lifetime frame channel every
    /// `upstream::run` task forwards live events into. Created once in
    /// `serve_on` and cloned into every upstream task regardless of which
    /// (or whether any) gateway WebSocket connection is currently live.
    ///
    /// This is deliberately NOT per-connection. A per-connection channel
    /// (the previous design) means an `upstream::run` task spawned under
    /// connection N is holding a `Sender` whose `Receiver` dies the moment
    /// connection N drops -- so after a reconnect (a brand-new connection
    /// N+1 with its own fresh channel), that task's every subsequent send
    /// fails silently forever, even though the task is deliberately kept
    /// alive across the outage. Hoisting the channel here means the
    /// `Sender` an upstream task holds is always wired to a live
    /// `Receiver` for the whole process lifetime, so a send only ever
    /// fails if the entire relay is shutting down.
    pub out_tx: mpsc::Sender<Frame>,
    /// The receiving half of the same channel. `mpsc::Receiver` is a single
    /// consumer, so this is behind a `Mutex`: each `run_frame_loop` locks it
    /// for exactly as long as its connection is the live one, drains it
    /// from inside its own inbound-frame `select!` loop (not a separate
    /// task -- see `registry::run_frame_loop`'s doc comment for why that
    /// distinction matters for ordering), and releases it when it returns.
    /// At most one connection ever holds the lock at a time, which is what
    /// keeps delivery ordered across a reconnect.
    pub out_rx: Arc<Mutex<mpsc::Receiver<Frame>>>,
    /// True while some connection's `run_frame_loop` currently holds
    /// `out_rx`'s lock -- i.e. while a gateway is actually attached and able
    /// to receive live forwarding, as opposed to mid-outage with nobody
    /// draining the channel at all. `upstream::run` reads this to decide
    /// whether a full `out_tx` buffer is safe to drop from (nobody's
    /// waiting on it; a future `ResumeRequest` will replay it from the log)
    /// or must be blocked on (someone's actively attached and behind, and
    /// no resume is coming to recover a frame dropped in that case). See
    /// `upstream::forward_or_drop`. Best-effort/advisory only -- the
    /// correctness guarantee always comes from persist-before-forward plus
    /// replay, never from this flag being perfectly synchronized with the
    /// mutex.
    pub out_attached: Arc<AtomicBool>,
}

pub async fn serve(
    cfg: Config,
    log: Arc<EventLog>,
    devices: Arc<DeviceRegistry>,
) -> anyhow::Result<()> {
    let listener = tokio::net::TcpListener::bind(cfg.relay_bind).await?;
    serve_on(listener, cfg, log, devices).await
}

/// Same as `serve`, but on a listener the caller already bound. Lets tests bind
/// port 0 and learn the real address before the server starts, without
/// changing anything about how a request is handled once it arrives.
pub async fn serve_on(
    listener: tokio::net::TcpListener,
    cfg: Config,
    log: Arc<EventLog>,
    devices: Arc<DeviceRegistry>,
) -> anyhow::Result<()> {
    let handshake_limiter = Arc::new(Semaphore::new(MAX_CONCURRENT_HANDSHAKES));
    let (out_tx, out_rx) = mpsc::channel::<Frame>(OUT_CHANNEL_CAPACITY);
    let state = RelayState {
        cfg,
        log,
        devices,
        handshake_limiter,
        out_tx,
        out_rx: Arc::new(Mutex::new(out_rx)),
        out_attached: Arc::new(AtomicBool::new(false)),
    };
    let app = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/link", get(upgrade))
        .with_state(state);
    tracing::info!(addr = ?listener.local_addr(), "relay listening");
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

/// Ceiling on total handshake duration, from the first frame read through
/// sending `hello_ack`. A connection limiter without a deadline on the bounded
/// phase is not a mitigation, it's a lockout vector: a peer that completes the
/// WebSocket upgrade and acquires a handshake permit, then sends nothing at
/// all, would otherwise hold that permit forever, and `MAX_CONCURRENT_HANDSHAKES`
/// such peers would lock out every legitimate gateway -- a handshake stall
/// turned into a total denial of service by the very limiter meant to bound
/// resource use. 10s is generous: the handshake is two round trips of
/// sub-kilobyte frames plus one signature verification; a legitimate gateway on
/// a bad link completes it in well under a second.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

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

/// Run the handshake under `HANDSHAKE_TIMEOUT`, then hand off to the frame loop.
///
/// `handshake_permit` bounds concurrent not-yet-authenticated connections (see
/// `MAX_CONCURRENT_HANDSHAKES`). It is owned by this function, not by the timed
/// `handshake` future below, and is dropped right after `hello_ack` is sent --
/// not held for the session's lifetime, and not held any differently on a
/// timeout than on any other rejection path already verified to release it. A
/// handful of long-lived authenticated gateway connections must not permanently
/// occupy handshake slots and lock out every later connection attempt.
async fn session(
    socket: WebSocket,
    state: RelayState,
    handshake_permit: OwnedSemaphorePermit,
) -> anyhow::Result<()> {
    let (mut sink, mut stream) = socket.split();

    // The entire pre-auth phase runs under one deadline, not a per-frame one:
    // a per-frame timeout would let an attacker send a single byte every
    // `HANDSHAKE_TIMEOUT` and stay connected indefinitely. This scope ends at
    // `hello_ack` -- it does not, and must not, wrap `run_frame_loop`, which is
    // expected to run for hours once a device is authenticated.
    let client_id = timeout(HANDSHAKE_TIMEOUT, handshake(&mut sink, &mut stream, &state))
        .await
        .map_err(|_| anyhow::anyhow!("handshake timed out after {HANDSHAKE_TIMEOUT:?}"))??;

    // Authentication succeeded: release the handshake slot before the
    // (potentially long-lived) frame loop takes over.
    drop(handshake_permit);

    crate::relay::registry::run_frame_loop(sink, stream, state, client_id).await
}

/// Runs `hello` -> `auth_challenge` -> `auth_response` -> `hello_ack` and
/// returns the authenticated `client_id`. Callers must bound this with
/// `HANDSHAKE_TIMEOUT` (via `session`) -- it awaits network I/O from an
/// unauthenticated peer with no deadline of its own.
async fn handshake(
    sink: &mut futures_util::stream::SplitSink<WebSocket, Message>,
    stream: &mut futures_util::stream::SplitStream<WebSocket>,
    state: &RelayState,
) -> anyhow::Result<String> {
    // 1. Expect `hello`.
    let hello = match next_frame(stream).await? {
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
        sink,
        &Frame::AuthChallenge(AuthChallenge {
            client_id: hello.client_id.clone(),
            nonce: nonce.clone(),
            server_time: server_time.clone(),
        }),
    )
    .await?;

    // 3. Verify the response.
    let resp = match next_frame(stream).await? {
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
        sink,
        &Frame::HelloAck(HelloAck {
            protocol_version: PROTOCOL_VERSION,
            relay_id: "relay_local".into(),
            server_time,
        }),
    )
    .await?;

    Ok(resp.client_id)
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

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
use moshllm_proto::{AuthChallenge, Frame, RequestId};
use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;
use tokio::sync::{mpsc, Mutex, OwnedSemaphorePermit, Semaphore};
use tokio::task::{AbortHandle, JoinHandle};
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
    /// Upstream `JoinHandle`s for in-flight requests, keyed by `RequestId`.
    ///
    /// Hoisted to `RelayState` for exactly the reason `out_tx`/`out_rx` were
    /// (see C2 in the final review): this used to be a `HashMap` local to
    /// `run_frame_loop`, created fresh per connection. After a reconnect a
    /// new connection's map starts empty, so `CancelRequest`'s
    /// `tasks.remove(&id)` found nothing, `abort()` never ran, and an
    /// abandoned Anthropic stream kept generating -- and billing -- forever,
    /// eventually overwriting an already-`Canceled` row with `Completed`.
    /// Sharing one map across every connection this process ever serves
    /// fixes that. Pruned by the background task `serve_on` spawns to drain
    /// `done_rx` -- see that field's doc comment -- so this does not grow
    /// for the life of the process.
    pub tasks: Arc<StdMutex<HashMap<RequestId, JoinHandle<()>>>>,
    /// Sending half of the process-lifetime "a request finished" channel.
    /// Cloned into every upstream task spawned for `Frame::StartRequest`, the
    /// same way `out_tx` is. Also hoisted for C2: the old per-connection
    /// `done_tx`/`done_rx` pair had the identical problem `tasks` did -- a
    /// task spawned under connection N held a `done_tx` wired to a receiver
    /// that died with connection N, so its completion signal after a
    /// reconnect went nowhere and its `tasks` entry was never pruned.
    /// `serve_on` spawns exactly one long-lived task that drains the
    /// matching `done_rx` and removes the finished request from `tasks`,
    /// independent of which (if any) gateway connection is currently
    /// attached -- pruning has no ordering dependency on WebSocket frame
    /// delivery, unlike `out_rx`, so it does not need to run inside a
    /// connection's own `select!` loop the way replay/live-forward do.
    pub done_tx: mpsc::Sender<RequestId>,
    /// The `AbortHandle` for whichever connection's frame loop is currently
    /// registered as "the" live one, if any. See C1 in the final review.
    ///
    /// A gateway connection whose peer vanishes with no FIN and no RST (a
    /// laptop's lid closing on Wi-Fi, the product's named case) leaves its
    /// `run_frame_loop` parked forever on `stream.next()`, never returning
    /// and therefore never dropping its `out_rx` `MutexGuard`. Before this
    /// field existed, a *second*, genuinely healthy reconnect attempt had no
    /// way to reclaim that lock except waiting for the wedged connection to
    /// notice on its own -- which, for a true half-open socket, is bounded
    /// only by the OS's TCP retransmission ceiling (on the order of 15
    /// minutes), during which the gateway had already flipped `connected =
    /// true` on `hello_ack` and silenced its own keepalive pings to Claude
    /// Code. Total silence, believed healthy, for every open stream.
    ///
    /// `ws::session` evicts unconditionally: this relay is single-tenant (one
    /// gateway), so a newly-authenticated connection always supersedes
    /// whatever was here before -- there is no legitimate reason for two
    /// live connections to exist at once, so there is nothing to lose by
    /// always treating the newest one as authoritative. Eviction aborts the
    /// predecessor's whole connection task, which -- being an ordinary Rust
    /// future getting dropped -- releases every resource it owned, including
    /// the `out_rx` `MutexGuard`, before the new connection proceeds to
    /// acquire it. See `registry::run_frame_loop`'s own doc comment for the
    /// bounded-lock backstop on top of this, and for why `hello_ack` is sent
    /// only after that acquisition succeeds, not before.
    pub current_conn: Arc<StdMutex<Option<AbortHandle>>>,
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

    // See `RelayState::tasks`/`RelayState::done_tx`'s doc comments. Pruning
    // has no ordering dependency on WebSocket frame delivery (unlike
    // `out_rx`), so it runs in its own long-lived task rather than inside
    // any one connection's `select!` loop -- it keeps working regardless of
    // how many times the gateway reconnects, or whether it's connected at
    // all right now.
    let tasks: Arc<StdMutex<HashMap<RequestId, JoinHandle<()>>>> =
        Arc::new(StdMutex::new(HashMap::new()));
    let (done_tx, mut done_rx) = mpsc::channel::<RequestId>(OUT_CHANNEL_CAPACITY);
    {
        let tasks = tasks.clone();
        tokio::spawn(async move {
            while let Some(id) = done_rx.recv().await {
                tasks.lock().unwrap().remove(&id);
            }
        });
    }

    let state = RelayState {
        cfg,
        log,
        devices,
        handshake_limiter,
        out_tx,
        out_rx: Arc::new(Mutex::new(out_rx)),
        out_attached: Arc::new(AtomicBool::new(false)),
        tasks,
        done_tx,
        current_conn: Arc::new(StdMutex::new(None)),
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

    // C1: evict any predecessor connection and register this one, both under
    // one lock acquisition so there is no window in which a third connection
    // could see an empty slot and race this one. See `RelayState::current_conn`'s
    // doc comment for why eviction is unconditional. Aborting an already
    // -finished predecessor's handle is a harmless no-op, so this is safe to
    // run even when there was nothing wedged at all.
    //
    // The frame loop itself is spawned as its own task specifically so this
    // function has an `AbortHandle` to hand a *future* connection -- without
    // that, the only handle available would be axum's own internal one for
    // this whole upgrade callback, which we don't get to see (see the
    // harness's `Tunnel` doc comment for the same "spawned tasks are not
    // structured children" lesson learned the hard way in this project).
    let handle = {
        let mut slot = state.current_conn.lock().unwrap();
        if let Some(prev) = slot.take() {
            // Re-review fix (minor): eviction is unconditional -- see this
            // function's own doc comment -- and runs on EVERY connection,
            // including the ordinary case where the predecessor already
            // exited cleanly moments ago and the slot just holds a stale,
            // already-finished handle. Warning unconditionally there made
            // this fire on every routine reconnect, indistinguishable from
            // the one case it exists to signal: a predecessor that was
            // genuinely still running -- i.e. actually wedged, per C1 --
            // when this new connection had to abort it out from under
            // itself. `is_finished()` is what tells those apart.
            if !prev.is_finished() {
                tracing::warn!(
                    %client_id,
                    "evicting a predecessor connection that never released out_rx -- see C1"
                );
            }
            prev.abort();
        }
        let state_for_loop = state.clone();
        let handle = tokio::spawn(crate::relay::registry::run_frame_loop(
            sink,
            stream,
            state_for_loop,
            client_id,
        ));
        *slot = Some(handle.abort_handle());
        handle
    };

    match handle.await {
        Ok(result) => result,
        // Only reachable if THIS connection was itself evicted by an even
        // newer one (or the task panicked) while it was attaching/running --
        // not an error worth propagating as a session failure, since a
        // successor is already taking over.
        Err(e) if e.is_cancelled() => {
            tracing::info!("connection superseded by a newer one");
            Ok(())
        }
        Err(e) => Err(anyhow::anyhow!("frame loop task panicked: {e}")),
    }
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
    send(
        sink,
        &Frame::AuthChallenge(AuthChallenge {
            client_id: hello.client_id.clone(),
            nonce: nonce.clone(),
            server_time: now_rfc3339(),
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

    // Deliberately does NOT send `hello_ack` here. `hello_ack` is what flips
    // the gateway's own `connected` flag and, with it, silences its
    // keepalive pings to Claude Code -- so sending it the moment signature
    // verification succeeds, before this connection has actually attached to
    // `out_rx` and can serve anything, is exactly the C1 bug from the final
    // review: a wedged predecessor could make attachment (and therefore real
    // service) arbitrarily delayed while the gateway already believes it's
    // connected. `registry::run_frame_loop` sends `hello_ack` itself, only
    // once it has successfully attached, computing its own `server_time` via
    // `now_rfc3339()` at the point it actually sends the ack.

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

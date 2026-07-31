use crate::relay::eventlog::{CreateOutcome, EventLog};
use crate::relay::ws::{now_rfc3339, send, RelayState, PROTOCOL_VERSION};
use axum::extract::ws::{Message, WebSocket};
use futures_util::StreamExt;
use moshllm_proto::{
    Frame, HelloAck, PingPong, RequestAck, RequestComplete, RequestError, RequestId,
    ResumeRequest, TerminalStatus,
};
use std::future::Future;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

type Sink = futures_util::stream::SplitSink<WebSocket, Message>;
type Stream = futures_util::stream::SplitStream<WebSocket>;

/// Bound on acquiring `out_rx` in `run_frame_loop`. By the time that function
/// is reached, `ws::session` has already evicted any predecessor connection
/// (see `RelayState::current_conn`), so this should resolve promptly; this
/// is a backstop against that assumption being wrong, not the primary
/// mechanism -- see C1 in the final review and `run_frame_loop`'s own doc
/// comment.
const ATTACH_TIMEOUT: Duration = Duration::from_secs(5);

/// Cadence at which `run_frame_loop` checks whether it has heard from the
/// gateway recently enough. Independent of `LINK_IDLE_TIMEOUT` itself so the
/// check granularity doesn't have to equal the deadline.
const IDLE_CHECK_INTERVAL: Duration = Duration::from_secs(5);

/// C1 (final review): if no inbound frame of any kind -- a real request
/// frame, or the gateway's own periodic keepalive `Ping` (see
/// `gateway::link::LINK_PING_INTERVAL`) -- arrives within this window, an
/// authenticated connection is treated as dead: `run_frame_loop` breaks
/// exactly as it would on a clean read-side close, releasing `out_rx`'s lock
/// and flipping `out_attached` back to `false`. This stands in for TCP's own
/// failure detection, which for a peer that vanishes with no FIN and no RST
/// (a laptop's lid closing on Wi-Fi) silently takes on the order of the OS's
/// TCP retransmission ceiling (~15 minutes) to fire on its own -- during
/// which, pre-fix, the gateway had already stopped pinging Claude Code.
///
/// 35s is generous relative to `LINK_PING_INTERVAL` (10s): three missed
/// keepalives plus margin for scheduling/network jitter, while still
/// recovering vastly faster than the retransmission ceiling and well inside
/// the ~295s ping-only tolerance Phase 0 measured Claude Code accepting.
const LINK_IDLE_TIMEOUT: Duration = Duration::from_secs(35);

/// Owns the WebSocket write half so a slow-but-not-closed gateway link can
/// never stall the frame loop below. A slow link is the expected operating
/// condition for this project, not an edge case; the frame loop hands frames
/// to this task over `write_rx` and never awaits the socket write itself.
/// Frames are written in the exact order this task receives them, and the
/// frame loop only ever enqueues in the order it produces or forwards
/// frames, so per-`request_id` ordering is preserved end to end.
async fn run_writer(mut sink: Sink, mut write_rx: mpsc::Receiver<Frame>) {
    while let Some(frame) = write_rx.recv().await {
        if let Err(e) = send(&mut sink, &frame).await {
            tracing::warn!(error = %e, "gateway write failed; writer task exiting");
            break;
        }
    }
}

/// Resets `RelayState::out_attached` to `false` when a connection's
/// `run_frame_loop` exits, regardless of which of its several return paths
/// (a clean disconnect via `break`, or an early return via `?`) that happens
/// through. Symmetric with `out_rx`'s `MutexGuard` releasing its lock on the
/// exact same scope exit -- both are ordinary Rust drop glue, not something
/// this function has to remember to do manually on every branch.
struct AttachedGuard(Arc<std::sync::atomic::AtomicBool>);

impl Drop for AttachedGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

/// Handles one `Frame::ResumeRequest`: replay whatever's logged since the
/// gateway's cursor, then -- if the request has already finished -- resend
/// `RequestComplete` so a lost terminal frame is self-healing (see below).
///
/// Split out of `run_frame_loop`'s `select!` body for two reasons: it's
/// independently testable without a WebSocket (see `tests::` below), and the
/// read-order argument in the next paragraph is easier to state, and easier
/// to keep correct under future edits, as a fact about one small function
/// than as a fact buried in one match arm of a much larger loop.
///
/// ## Why `terminal_status` is read BEFORE `events_after`, not after
///
/// A second round of review on this same fix caught a second race, in the
/// same class as the one `run_frame_loop`'s own doc comment describes:
/// `events_after` and `terminal_status` are two independent, unsynchronized
/// SQL reads, and `upstream::run` can complete the request -- persisting its
/// final events, calling `mark_terminal`, and enqueueing those events into
/// `out_rx` -- concurrently, on another task, at any point. The original
/// (buggy) order read `events_after` first, then `terminal_status`. If the
/// request finished in the gap between those two reads, `events_after`'s
/// snapshot would miss the newly-committed tail events (they didn't exist
/// yet when it ran) while `terminal_status`'s later read would already see
/// `Completed`/`Failed`/`Canceled` -- so this function would send
/// `RequestComplete` immediately, without ever having replayed the tail. On
/// the gateway, `RequestComplete` triggers `streams.unregister` at once, so
/// those tail events -- durably logged, and possibly still sitting queued in
/// `out_rx` waiting for a later `select!` iteration -- would arrive at an
/// already-unregistered stream and be silently dropped by `Router::emit`.
/// Because `mark_terminal` has already run, the gateway's `load_active`
/// never surfaces the request again either, so no future resume recovers
/// it: a silent, unrecoverable content gap, reached by a different
/// mechanism than the two bugs before it in this same area, but the same
/// outcome.
///
/// The fix is to read `terminal_status` FIRST and `events_after` SECOND.
/// This is safe because of an invariant that holds in every single code path
/// through `upstream::run` (request-open failure, non-2xx status, mid-stream
/// read error, an append that itself fails, and the normal completion path
/// -- all five call `mark_terminal` only after every `append_event` call on
/// that same path has already been `.await`ed, i.e. already committed; see
/// `upstream.rs` for each): **`mark_terminal` for a given request never runs
/// until every event that request will ever have has already committed.**
/// So if this function's first read finds the request terminal, every one
/// of its events is *already* committed by the time that read returns --
/// which means the second read, `events_after` (which starts strictly after
/// the first read's `.await` resolves, since this is all one sequential
/// task), is guaranteed to observe a database state at least as fresh as
/// what the first read saw, and therefore returns the complete set. If the
/// first read instead finds the request NOT yet terminal, this function
/// simply doesn't send a terminal frame, and whatever the request goes on to
/// produce arrives normally -- live, through `out_rx`, or via a later
/// resume -- exactly as before this fix.
///
/// `between_reads` is a test-only synchronization seam: production's one
/// call site (in `run_frame_loop`) always passes a no-op (`|| async {}`), so
/// it has zero effect there. A test can pass a closure that performs exactly
/// the "request finishes in the gap" scenario above -- deterministically,
/// not by racing real tasks and hoping the scheduler lands them in the right
/// order -- because it runs, by construction, strictly between the two
/// reads. See `tests::resume_delivers_a_tail_event_that_completes_between_the_terminal_and_events_reads`.
async fn handle_resume<F, Fut>(
    log: &EventLog,
    r: ResumeRequest,
    write_tx: &mpsc::Sender<Frame>,
    between_reads: F,
) -> anyhow::Result<()>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = ()>,
{
    let write_err = || anyhow::anyhow!("gateway writer task closed");

    let terminal = log.terminal_status(&r.request_id).await?;

    between_reads().await;

    let events = log.events_after(&r.request_id, r.last_seen_server_seq).await?;
    tracing::info!(
        request_id = %r.request_id,
        from = r.last_seen_server_seq,
        count = events.len(),
        "replaying"
    );
    for e in events {
        // I3 (final review): the relay's own internal failure record -- an
        // `event_name == "error"` row `upstream::run` appends at the point it
        // fails -- is never Anthropic-shaped (its payload is one of two ad
        // hoc internal shapes; see `is_relay_internal_error_record` below),
        // unlike the `RequestError` frame a LIVE failure sends, which the
        // gateway renders correctly via `anthropic_error_event`. Forwarding
        // this raw record as a `ServerEvent` on replay -- the old behavior --
        // handed Claude Code's SDK an `event: error` block it cannot parse,
        // followed by a plain close with no `message_stop`.
        //
        // Re-review fix (Important): the ORIGINAL fix here suppressed by
        // `event_name == "error"` alone -- wrong, because Anthropic's own
        // genuine in-stream `event: error` block (a real API error mid-
        // stream, distinct from this relay's bookkeeping, which the request
        // can still go on to complete after) is parsed by
        // `upstream::parse_sse_block` into that exact same event name. That
        // suppressed a real error Claude Code was supposed to see, silently,
        // only on replay -- the live path (a plain `ServerEvent` passthrough)
        // never had this bug, so it was asymmetric and easy to miss. The
        // discriminator has to be the PAYLOAD SHAPE, not the name: this
        // relay's own records are always exactly `{"message": ...}` or
        // exactly `{"status": ..., "body": ...}` (see `upstream.rs`'s two
        // `append_event(&id, "error", ...)` call sites), which Anthropic's
        // own error shape (`{"type": "error", "error": {...}}`) never
        // matches. See `is_relay_internal_error_record`.
        //
        // Only this relay's own record is ever suppressed; the terminal-
        // status branch below reconstructs and sends a proper `RequestError`
        // instead when this request ended in `Failed`, reusing the exact
        // same rendering path (`gateway::inbound`'s `RequestError` handler) a
        // live failure already uses. A genuine Anthropic error event is
        // replayed normally, like any other content.
        if e.event_name == "error" && is_relay_internal_error_record(&e.event_data) {
            continue;
        }
        write_tx.send(Frame::ServerEvent(e)).await.map_err(|_| write_err())?;
    }

    // Self-healing for terminal frames. `RequestComplete`/`RequestError` are
    // each sent exactly once, live, by `upstream::run` when the request
    // finishes -- and, like any other frame, can be lost in the narrow
    // window where a connection's hold on `out_rx` changes hands (see
    // `run_frame_loop`'s doc comment). Unlike a `ServerEvent`, there is no
    // automatic replay of that specific frame: `events_after` only returns
    // logged SSE events, and `gateway::inbound` only issues `ResumeRequest`
    // once per reconnect, so nothing else would ever ask again.
    if let Some(terminal) = terminal {
        if terminal.status == TerminalStatus::Failed {
            // See the loop above: reconstruct a best-effort `RequestError`
            // from the raw record instead of `RequestComplete`, so a client
            // reconnecting after the request already failed sees the same
            // Anthropic-shaped error a client watching live would have.
            let (message, status_code) =
                reconstruct_error(log, &r.request_id, terminal.final_server_seq).await?;
            write_tx
                .send(Frame::RequestError(RequestError {
                    request_id: r.request_id,
                    server_seq: terminal.final_server_seq,
                    source: "relay".into(),
                    retryable: status_code
                        .map(|s| matches!(s, 401 | 429 | 500..=599))
                        .unwrap_or(true),
                    status_code,
                    message,
                }))
                .await
                .map_err(|_| write_err())?;
        } else {
            write_tx
                .send(Frame::RequestComplete(RequestComplete {
                    request_id: r.request_id,
                    final_server_seq: terminal.final_server_seq,
                    status: terminal.status,
                    upstream_message_id: terminal.upstream_message_id,
                }))
                .await
                .map_err(|_| write_err())?;
        }
    }

    Ok(())
}

/// True if `data` is EXACTLY one of the two shapes `upstream::run` writes at
/// its own two `append_event(&id, "error", ...)` call sites -- `{"message":
/// _}` (open failure, mid-stream read error, append failure) or `{"status":
/// _, "body": _}` (a non-2xx upstream response) -- and therefore a
/// relay-internal bookkeeping record, never something to show a client
/// directly.
///
/// Deliberately an exact key-set match, not a looser "has a message field"
/// heuristic: Anthropic's own genuine in-stream error shape is `{"type":
/// "error", "error": {"type": ..., "message": ...}}`, which has neither a
/// top-level `message` nor a top-level `status`/`body` pair, so it can never
/// collide with either internal shape here. See `handle_resume`'s doc
/// comment on its call site for why this -- not `event_name` alone, which
/// both an internal record and a genuine Anthropic error event equally
/// carry -- has to be the discriminator.
fn is_relay_internal_error_record(data: &serde_json::Value) -> bool {
    let Some(obj) = data.as_object() else { return false };
    let keys: std::collections::BTreeSet<&str> = obj.keys().map(|s| s.as_str()).collect();
    let message_shape: std::collections::BTreeSet<&str> = ["message"].into_iter().collect();
    let status_shape: std::collections::BTreeSet<&str> = ["status", "body"].into_iter().collect();
    keys == message_shape || keys == status_shape
}

/// Best-effort reconstruction of the `(message, status_code)` a live
/// `RequestError` would have carried, from the raw `event_name == "error"`
/// row `upstream::run` persists at failure time (see its five terminal
/// paths). That row has one of two ad hoc shapes depending on which path
/// produced it: `{"status": u16, "body": str}` for a non-2xx upstream
/// response, or `{"message": str}` for everything else (open failure,
/// mid-stream read error, append failure). `source`/`retryable` aren't
/// persisted at all, so the caller derives `retryable` the same way
/// `upstream::run` itself does; `source` is always reported as `"relay"`
/// here since the original value isn't recoverable and `gateway::inbound`'s
/// `RequestError` handler never reads it anyway.
///
/// Looks the row up directly by `final_server_seq` (the exact `server_seq`
/// `mark_terminal` recorded for it) rather than trusting it to be present in
/// whatever `events_after` window the caller already fetched -- that window
/// starts at the gateway's cursor, which may be past the error event if the
/// client already saw it delivered live before the connection that's
/// resuming now. This read happens strictly after `handle_resume`'s own
/// `events_after` read, so by the same invariant that read relies on
/// (`mark_terminal` never runs until every event on that path has already
/// committed), it is guaranteed to find the row.
///
/// Never fails outright: a `Failed` request without a recoverable error row
/// (should not happen, but this is best-effort by design, not something
/// worth making replay itself fail over) still gets a generic, parseable
/// message rather than nothing.
async fn reconstruct_error(
    log: &EventLog,
    id: &RequestId,
    final_server_seq: u64,
) -> anyhow::Result<(String, Option<u16>)> {
    let events = log.events_after(id, final_server_seq.saturating_sub(1)).await?;
    let Some(raw) = events.into_iter().find(|e| {
        e.event_name == "error"
            && e.server_seq == final_server_seq
            && is_relay_internal_error_record(&e.event_data)
    }) else {
        return Ok(("the relay recorded a failure for this request".into(), None));
    };
    if let Some(status) = raw.event_data.get("status").and_then(|v| v.as_u64()) {
        let body = raw.event_data.get("body").and_then(|v| v.as_str()).unwrap_or_default();
        Ok((body.to_string(), Some(status as u16)))
    } else {
        let message = raw
            .event_data
            .get("message")
            .and_then(|v| v.as_str())
            .unwrap_or("upstream request failed")
            .to_string();
        Ok((message, None))
    }
}

/// Runs one gateway WebSocket connection: authenticate-then-loop, forwarding
/// live upstream events, replaying on resume, and dispatching new requests.
///
/// ## Why `out_rx` is drained here, in this loop's own `select!`, and not by
/// a separate spawned task
///
/// `state.out_rx` (see `RelayState::out_rx`'s doc comment) is a
/// process-lifetime channel shared across every connection this relay ever
/// serves, specifically so a `upstream::run` task spawned under a previous
/// connection keeps forwarding successfully after a reconnect instead of
/// hitting a permanently-closed channel. Because `mpsc::Receiver::recv`
/// takes `&mut self`, only one task anywhere may be mid-`.recv()` on it at a
/// time -- enforced by wrapping it in a `Mutex`.
///
/// An earlier version of this fix drained that `Mutex<Receiver>` from a
/// second, separately spawned task running alongside this loop. That was
/// wrong: that task and this loop's own `Frame::ResumeRequest` handler
/// (below) both held a clone of `write_tx` and could call `.send()` on it
/// concurrently. `mpsc::Sender` gives no ordering guarantee *across*
/// concurrent senders, only within one sender's own calls, so a live event
/// forwarded by the other task could reach `write_tx` -- and therefore the
/// gateway -- ahead of an in-flight replay for the same `request_id`. That
/// is a genuine reorder, not the harmless duplicate `should_emit` exists to
/// absorb: the gateway advances its cursor to whatever `server_seq` it saw
/// most recently and permanently discards anything at or below it, so a
/// later-arriving *lower* `server_seq` (an in-flight replay's still-pending
/// events, overtaken by a higher-numbered live event) would be silently and
/// unrecoverably dropped.
///
/// The fix is to not have two producers at all: `out_rx` is locked once, at
/// the top of this function, for this connection's entire lifetime, and
/// drained as one more arm of the same `select!` loop that already handles
/// inbound frames (including `ResumeRequest`'s replay). With only one task
/// ever calling `write_tx.send`, that task's own single-threaded control
/// flow is what serializes "replay" and "live forward" -- exactly the same
/// way it already serializes `StartRequest`, `CancelRequest`, and `Ping`
/// handling against each other. This is a structural guarantee (there is
/// only one producer, full stop), not a timing-dependent one.
///
/// ## The old-connection/new-connection overlap window (C1, final review)
///
/// A reconnecting gateway's new connection blocks on `out_rx_arc.lock()`
/// until the previous connection's loop returns and drops its `MutexGuard`.
/// That return normally happens the moment this loop's own `stream.next()`
/// learns the WebSocket read side is gone (the `break` below) or a write
/// fails outright (the `?` paths). But for a peer that vanishes with no FIN
/// and no RST at all -- a laptop's lid closing on Wi-Fi, the product's named
/// case -- `stream.next()` never resolves either way, and the old loop would
/// block forever, holding `out_rx`'s guard forever, wedging every future
/// connection behind it: the entire relay goes silent for every open stream
/// while the gateway (having already gotten `hello_ack` from a *new*
/// connection that never actually got to attach) believes it's fine and
/// stops pinging Claude Code. This was a real bug shipped in an earlier round
/// of this project's own reconnect fixes, caught by the final whole-branch
/// review as C1.
///
/// Two mechanisms close it, together:
///
/// 1. **Eviction.** `ws::session` unconditionally aborts whatever connection
///    is currently registered in `RelayState::current_conn` before spawning
///    this loop for a new one -- see that field's doc comment. Aborting a
///    tokio task drops its future (and everything it owns, including an
///    `out_rx` `MutexGuard` parked mid-`.await`) essentially immediately, the
///    same mechanism `tests::a_sender_that_outlives_a_connection_swap_...`
///    below exercises directly. So by the time THIS loop reaches the
///    `out_rx_arc.lock()` call just below, any predecessor is already gone,
///    and the lock acquires promptly -- not after waiting for a wedged
///    peer's own detection, which is what made this bug possible in the
///    first place.
/// 2. **A bounded lock, as a backstop.** The `tokio::time::timeout` wrapping
///    that same `lock()` call means that even if eviction somehow failed to
///    free the guard promptly, this connection fails loudly (and gets torn
///    down, retried by the gateway) rather than becoming a second wedged
///    connection stacked on the first.
///
/// This is also why `hello_ack` is sent from inside THIS function -- after
/// `out_rx` is actually held, not before: sending it any earlier (as the
/// handshake used to) tells the gateway it's connected, and the gateway's
/// own `ping_wrapped` stops emitting keepalives to Claude Code on exactly
/// that signal. If attachment could still be delayed behind a predecessor at
/// that point, the gateway would go silent for nothing. See `ws::handshake`'s
/// doc comment for the send site this replaced.
///
/// Independently of eviction, this loop also enforces its own read-idle
/// deadline (`LINK_IDLE_TIMEOUT`, in the `select!` below) so a connection
/// with no successor ever arriving -- e.g. the gateway process crashed
/// outright rather than reconnecting -- does not hold `out_rx`, a live
/// upstream `forward_or_drop` decision, and a real OS socket forever either;
/// it self-heals on its own timeline instead of only via a future eviction.
pub async fn run_frame_loop(
    sink: Sink,
    mut stream: Stream,
    state: RelayState,
    client_id: String,
) -> anyhow::Result<()> {
    // The socket write is handed off to a dedicated task (`run_writer`) so a
    // slow gateway link never blocks this loop's inbound processing or its
    // forwarding for unrelated requests. Bounded, not dropped: a full
    // channel provides backpressure -- a visible, eventual failure -- rather
    // than silently discarding an event that can never be replayed once
    // dropped. Backpressure is allowed to reach the upstream tasks (their own
    // `out_tx.send` await) under sustained slowness; that is an acceptable,
    // visible degradation for v0.
    let (write_tx, write_rx) = mpsc::channel::<Frame>(4096);
    let writer = tokio::spawn(run_writer(sink, write_rx));

    // Every upstream task forwards live frames through `state.out_tx` --
    // hoisted to `RelayState` and shared across every connection this
    // process ever serves. See `RelayState::out_tx`'s doc comment for why.
    let out_tx = state.out_tx.clone();

    // Lock the shared receiver for this connection's lifetime; see this
    // function's own doc comment above for why draining it here, in this
    // loop's `select!`, rather than in a separate task, is what keeps
    // ordering intact across a reconnect. `out_rx_arc` is a private clone of
    // `state.out_rx`'s `Arc` purely so the `MutexGuard` below borrows from a
    // value this function owns outright rather than from `state` itself.
    //
    // Bounded (C1): by the time this task is spawned, `ws::session` has
    // already evicted any predecessor holding this lock, so it should
    // acquire promptly. `ATTACH_TIMEOUT` is a backstop against that
    // assumption somehow being wrong, not the primary mechanism -- see this
    // function's own doc comment.
    let out_rx_arc = state.out_rx.clone();
    let mut out_rx = match tokio::time::timeout(ATTACH_TIMEOUT, out_rx_arc.lock()).await {
        Ok(guard) => guard,
        Err(_) => anyhow::bail!(
            "timed out acquiring out_rx after {ATTACH_TIMEOUT:?}, even though any predecessor \
             should already have been evicted; refusing to hang this connection too"
        ),
    };

    // Only now -- with `out_rx` actually held -- can this connection replay
    // history or forward a live event. Tell the gateway it's live ONLY at
    // this point, never earlier: see this function's own doc comment for why
    // sending `hello_ack` any sooner is the C1 bug.
    write_tx
        .send(Frame::HelloAck(HelloAck {
            protocol_version: PROTOCOL_VERSION,
            relay_id: "relay_local".into(),
            server_time: now_rfc3339(),
        }))
        .await
        .map_err(|_| anyhow::anyhow!("gateway writer task closed before hello_ack"))?;

    // Advertise that a connection is now attached and actually draining
    // `out_rx`, so `upstream::forward_or_drop` can distinguish "nobody's
    // here; a future resume will replay it" (safe to drop under
    // backpressure) from "someone's here and behind" (not safe -- no resume
    // is coming to recover a frame dropped in that case). See
    // `RelayState::out_attached`'s doc comment.
    state.out_attached.store(true, Ordering::Relaxed);
    let _attached = AttachedGuard(state.out_attached.clone());

    let write_err = || anyhow::anyhow!("gateway writer task closed");

    // C1's read-idle deadline. `last_frame_at` is updated on ANY inbound
    // message (including the gateway's own periodic keepalive `Ping` -- see
    // `gateway::link::LINK_PING_INTERVAL`, which exists specifically so this
    // has legitimate traffic to reset against even when nothing else is
    // happening). `idle_check` is a separate, fixed-cadence ticker rather
    // than a per-iteration `tokio::time::timeout` wrapping `stream.next()`:
    // `select!` recreates each arm's future fresh on every loop iteration, so
    // wrapping just the read arm in a timeout would get a brand-new deadline
    // every time *any* arm fires (e.g. `out_rx` forwarding a live event),
    // even though no read actually happened -- exactly the kind of thing
    // that would let unrelated traffic mask a genuinely dead read side
    // indefinitely. Tracking wall-clock time explicitly and checking it on
    // its own ticker avoids that.
    let mut last_frame_at = Instant::now();
    let mut idle_check = tokio::time::interval(IDLE_CHECK_INTERVAL);
    idle_check.tick().await; // consume the immediate first tick

    loop {
        tokio::select! {
            outbound = out_rx.recv() => match outbound {
                Some(frame) => write_tx.send(frame).await.map_err(|_| write_err())?,
                None => return Ok(()),
            },
            _ = idle_check.tick() => {
                if last_frame_at.elapsed() >= LINK_IDLE_TIMEOUT {
                    tracing::warn!(
                        %client_id,
                        idle = ?last_frame_at.elapsed(),
                        "no inbound frame within the read-idle deadline; treating link as dead"
                    );
                    break;
                }
            }
            inbound = stream.next() => {
                let Some(msg) = inbound else { break };
                last_frame_at = Instant::now();
                let Message::Text(text) = msg? else { continue };
                let frame: Frame = match serde_json::from_str(&text) {
                    Ok(f) => f,
                    Err(e) => {
                        tracing::warn!(error = %e, "undecodable frame; ignoring");
                        continue;
                    }
                };

                match frame {
                    Frame::StartRequest(req) => {
                        let id = req.request_id.clone();
                        let outcome = state
                            .log
                            .create_request(
                                &id,
                                &req.body_hash,
                                &req.headers,
                                &req.body.to_string(),
                                &client_id,
                            )
                            .await?;

                        match outcome {
                            CreateOutcome::Conflict { existing_body_hash } => {
                                write_tx.send(Frame::RequestAck(RequestAck {
                                    request_id: id,
                                    accepted: false,
                                    next_server_seq: 0,
                                    conflict: Some(format!(
                                        "body_hash mismatch: existing {existing_body_hash}"
                                    )),
                                })).await.map_err(|_| write_err())?;
                            }
                            CreateOutcome::AlreadyExists { next_server_seq } => {
                                // A retry. Do NOT open a second upstream request.
                                tracing::info!(%id, "start_request retry; not re-opening upstream");
                                write_tx.send(Frame::RequestAck(RequestAck {
                                    request_id: id.clone(),
                                    accepted: true,
                                    next_server_seq,
                                    conflict: None,
                                })).await.map_err(|_| write_err())?;
                                // I1+I5 (final review): the gateway now only
                                // marks a request `sent_upstream` on a real
                                // `RequestAck` (see `gateway::inbound`), not
                                // eagerly on local enqueue. That makes this
                                // arm reachable in a case it previously
                                // wasn't: the gateway's earlier attempt
                                // reached the relay and created the request,
                                // but the connection dropped before the ack
                                // got back, so the gateway's journal still
                                // shows `sent_upstream = false` and it
                                // legitimately retries `start_request` after
                                // reconnecting. The gateway's local `Router`
                                // entry for this request is therefore brand
                                // new (cursor at 0, per `Router::register`),
                                // so without a replay here it would silently
                                // never see events 1..N -- exactly what the
                                // old bare ack (accepted: true and nothing
                                // else) produced. Treat it exactly like an
                                // implicit `ResumeRequest` from the start.
                                handle_resume(
                                    &state.log,
                                    ResumeRequest { request_id: id, last_seen_server_seq: 0 },
                                    &write_tx,
                                    || async {},
                                )
                                .await?;
                            }
                            CreateOutcome::Created => {
                                write_tx.send(Frame::RequestAck(RequestAck {
                                    request_id: id.clone(),
                                    accepted: true,
                                    next_server_seq: 1,
                                    conflict: None,
                                })).await.map_err(|_| write_err())?;
                                let upstream_id = id.clone();
                                let done_tx = state.done_tx.clone();
                                let log = state.log.clone();
                                let out_tx = out_tx.clone();
                                let attached = state.out_attached.clone();
                                let handle = tokio::spawn(async move {
                                    crate::relay::upstream::run(
                                        upstream_id.clone(),
                                        req.path,
                                        req.body.to_string(),
                                        req.headers,
                                        Some(req.upstream_credential),
                                        log,
                                        out_tx,
                                        attached,
                                    )
                                    .await;
                                    // Best-effort: if the pruning task is
                                    // gone (process shutting down), there is
                                    // nothing left to clean up.
                                    let _ = done_tx.send(upstream_id).await;
                                });
                                // C2: `state.tasks` is process-lifetime, not
                                // per-connection -- see `RelayState::tasks`'s
                                // doc comment for why that's what makes
                                // `CancelRequest` able to find and abort this
                                // handle after a reconnect.
                                state.tasks.lock().unwrap().insert(id, handle);
                            }
                        }
                    }

                    Frame::ResumeRequest(r) => {
                        handle_resume(&state.log, r, &write_tx, || async {}).await?;
                    }

                    Frame::CancelRequest(c) => {
                        // C2: reads from `state.tasks`, the shared,
                        // process-lifetime map -- so this finds the handle
                        // even when the request was started under a
                        // connection that has since been replaced by a
                        // reconnect, which is the whole point of the fix.
                        if let Some(h) = state.tasks.lock().unwrap().remove(&c.request_id) {
                            h.abort();
                        }
                        let final_seq = state
                            .log
                            .events_after(&c.request_id, 0)
                            .await?
                            .last()
                            .map(|e| e.server_seq)
                            .unwrap_or(0);
                        state
                            .log
                            .mark_terminal(
                                &c.request_id,
                                moshllm_proto::TerminalStatus::Canceled,
                                final_seq,
                                None,
                            )
                            .await?;
                        tracing::info!(request_id = %c.request_id, reason = %c.reason, "canceled");
                    }

                    Frame::Ping(p) => write_tx
                        .send(Frame::Pong(PingPong { nonce: p.nonce }))
                        .await
                        .map_err(|_| write_err())?,

                    other => tracing::debug!("relay ignoring {other:?}"),
                }
            }
        }
    }

    // The gateway disconnected. Deliberately do NOT abort the upstream tasks:
    // holding those Anthropic streams open through a client-side outage is the
    // entire purpose of the relay. Dropping `write_tx` lets the writer task
    // drain and exit on its own; we don't wait for it. `out_rx` (the
    // `MutexGuard`) and `_attached` fall out of scope at the end of this
    // function on every path -- this `break`'s fallthrough and every `?`
    // above alike -- which is what releases the shared receiver's lock and
    // flips `out_attached` back to `false` immediately, via ordinary Rust
    // drop glue rather than something this function has to remember to do.
    drop(write_tx);
    drop(writer);
    tracing::info!(
        %client_id,
        active = state.tasks.lock().unwrap().len(),
        "gateway detached; upstream tasks continue"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::relay::eventlog::EventLog;
    use moshllm_proto::TerminalStatus;
    use std::time::Duration;

    /// Reproduces, deterministically, the exact race a second round of
    /// review caught: the request finishes -- its tail event commits and
    /// `mark_terminal` runs -- strictly *between* `handle_resume`'s
    /// `terminal_status` read and its `events_after` read. See
    /// `handle_resume`'s doc comment for the full argument for why reading
    /// `terminal_status` first (this function's actual, fixed order) is what
    /// makes that safe.
    ///
    /// Deterministic by construction, not by racing real tasks and hoping
    /// the scheduler lands them in the dangerous window: `between_reads` is
    /// a synchronization seam `handle_resume` invokes at exactly the point
    /// between its two reads, so the "concurrent completion" performed here
    /// always lands there, every run, with no dependency on tokio's or
    /// sqlx's internal scheduling behavior.
    #[tokio::test]
    async fn resume_delivers_a_tail_event_that_completes_between_the_terminal_and_events_reads() {
        let log = EventLog::open_memory().await.unwrap();
        let id = RequestId::from_string("req_1".into());
        log.create_request(&id, "sha256:a", &vec![], "{}", "c").await.unwrap();
        log.append_event(&id, "content_block_delta", &serde_json::json!({"index": 0}))
            .await
            .unwrap();

        let (write_tx, mut write_rx) = mpsc::channel::<Frame>(8);
        let r = ResumeRequest { request_id: id.clone(), last_seen_server_seq: 0 };

        handle_resume(&log, r, &write_tx, || async {
            // Runs strictly between handle_resume's two reads: the request
            // finishes right in the gap the old (buggy) order was exposed
            // to. Under the fixed order, `terminal_status` has ALREADY been
            // read (and found not-yet-terminal) by the time this runs, so
            // the still-to-come `events_after` read is what has to (and, by
            // the invariant, must) pick up this tail event.
            let seq = log
                .append_event(&id, "message_stop", &serde_json::json!({"type": "message_stop"}))
                .await
                .unwrap();
            log.mark_terminal(&id, TerminalStatus::Completed, seq, None).await.unwrap();
        })
        .await
        .unwrap();

        drop(write_tx);
        let mut sent = Vec::new();
        while let Some(f) = write_rx.recv().await {
            sent.push(f);
        }

        // The critical property: no event is ever lost, no matter exactly
        // when -- relative to this resume's two reads -- the request
        // happens to finish. The tail event that committed strictly between
        // the two reads must still be replayed, in order.
        let event_names: Vec<&str> = sent
            .iter()
            .filter_map(|f| match f {
                Frame::ServerEvent(e) => Some(e.event_name.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(
            event_names,
            vec!["content_block_delta", "message_stop"],
            "the tail event that committed between the two reads must still be replayed, \
             in order, not silently dropped; got frames: {sent:?}"
        );

        // Whether `RequestComplete` accompanies *this* resume, or arrives
        // moments later, live, through `out_rx` (`upstream::run` always
        // sends it right after `mark_terminal`, unconditionally -- not
        // modeled by this EventLog-only test), is secondary. This
        // function's terminal check reflects what was true at the moment it
        // ran -- not yet terminal, in this exact race outcome -- and
        // deliberately does not re-check after replaying: re-checking would
        // just reopen the same race one step further out, unboundedly.
        // Losing events is the unrecoverable failure mode this fix closes;
        // a `RequestComplete` arriving one round-trip later via the live
        // channel is not a loss at all.
        assert!(
            matches!(sent.last(), Some(Frame::ServerEvent(_))),
            "no RequestComplete is expected from this resume in this exact race outcome \
             (the terminal_status read genuinely found the request not yet terminal); \
             got: {sent:?}"
        );
    }

    /// Pins the exact property the train-tunnel acceptance test exercises
    /// end to end (HTTP -> gateway -> tunnel -> relay -> stub Anthropic,
    /// ~3s) at the unit level in milliseconds: an `out_tx` sender that
    /// outlives a connection swap -- exactly what a surviving
    /// `upstream::run` task holds across a reconnect -- still gets its
    /// frames delivered once a *new* connection locks `out_rx`, without
    /// needing a WebSocket, an `EventLog`, or any other scaffolding.
    ///
    /// Mirrors `run_frame_loop`'s actual mechanism: each "connection" here
    /// is a task that locks the shared `Mutex<Receiver>` for its lifetime
    /// and drains it via `recv()`, exactly like the `outbound = out_rx.recv()`
    /// arm in `run_frame_loop`'s `select!` -- just without that loop's other,
    /// unrelated inbound-frame handling, which needs a real WebSocket to
    /// exercise.
    #[tokio::test]
    async fn a_sender_that_outlives_a_connection_swap_is_delivered_by_the_new_connection() {
        let (out_tx, out_rx) = mpsc::channel::<Frame>(8);
        let out_rx = Arc::new(tokio::sync::Mutex::new(out_rx));

        // "Connection 1": locks `out_rx`, then dies (mirroring
        // `run_frame_loop` returning -- and therefore dropping its
        // `MutexGuard` via ordinary scope exit -- the instant it learns its
        // WebSocket is gone) before anything is ever sent through it.
        let out_rx1 = out_rx.clone();
        let conn1 = tokio::spawn(async move {
            let mut guard = out_rx1.lock().await;
            // Stands in for `run_frame_loop`'s `select!` waiting on
            // `out_rx.recv()` alongside its other arms; nothing arrives
            // before this task is aborted below, same as a connection dying
            // with no in-flight traffic.
            let _ = guard.recv().await;
        });
        // Give it a chance to actually acquire the lock before killing it,
        // so this test exercises the handoff, not just an uncontended lock.
        tokio::task::yield_now().await;
        conn1.abort();
        // Aborting drops everything the task owned, including the
        // `MutexGuard` -- the same release `run_frame_loop` gets for free
        // from a normal `break`/`?` return. Give the runtime a moment to
        // actually run that drop glue before connection 2 tries to lock.
        tokio::task::yield_now().await;

        // "Connection 2": a fresh lock for the reconnect, exactly as a new
        // `run_frame_loop` invocation acquires one at its own top.
        let (write_tx2, mut write_rx2) = mpsc::channel::<Frame>(8);
        let out_rx2 = out_rx.clone();
        let _conn2 = tokio::spawn(async move {
            let mut guard = out_rx2.lock().await;
            while let Some(frame) = guard.recv().await {
                if write_tx2.send(frame).await.is_err() {
                    break;
                }
            }
        });

        // The still-running upstream task's `out_tx` -- unaffected by the
        // swap above, exactly like the real one -- sends a post-reconnect
        // event (e.g. `message_stop`).
        let id = RequestId::from_string("req_1".into());
        out_tx
            .send(Frame::ServerEvent(moshllm_proto::ServerEvent {
                request_id: id,
                server_seq: 1,
                event_name: "message_stop".into(),
                event_data: serde_json::json!({}),
            }))
            .await
            .expect("out_tx must still accept sends after the connection swap");

        let got = tokio::time::timeout(Duration::from_secs(2), write_rx2.recv())
            .await
            .expect("the new connection never delivered the post-swap frame")
            .expect("write channel closed unexpectedly");
        match got {
            Frame::ServerEvent(e) => {
                assert_eq!(e.event_name, "message_stop");
                assert_eq!(e.server_seq, 1);
            }
            other => panic!("unexpected frame: {other:?}"),
        }
    }

    // -- I3 (final review): replayed errors must be Anthropic-shaped -------

    /// A `Failed` request's raw `event_name == "error"` record must NOT be
    /// replayed verbatim as a `ServerEvent` -- its payload (here, the
    /// non-2xx shape: `{"status", "body"}`) is not something Claude Code's
    /// SDK can parse as an `error` SSE block. `handle_resume` must instead
    /// suppress it and send a reconstructed `RequestError` -- the same frame
    /// type a LIVE failure sends, which `gateway::inbound` already renders
    /// correctly via `anthropic_error_event`.
    #[tokio::test]
    async fn a_replayed_failure_sends_request_error_not_the_raw_internal_record() {
        let log = EventLog::open_memory().await.unwrap();
        let id = RequestId::from_string("req_1".into());
        log.create_request(&id, "sha256:a", &vec![], "{}", "c").await.unwrap();
        log.append_event(&id, "content_block_delta", &serde_json::json!({"index": 0}))
            .await
            .unwrap();
        let error_seq = log
            .append_event(
                &id,
                "error",
                &serde_json::json!({"status": 529, "body": "Overloaded"}),
            )
            .await
            .unwrap();
        log.mark_terminal(&id, TerminalStatus::Failed, error_seq, None).await.unwrap();

        let (write_tx, mut write_rx) = mpsc::channel::<Frame>(8);
        let r = ResumeRequest { request_id: id.clone(), last_seen_server_seq: 0 };
        handle_resume(&log, r, &write_tx, || async {}).await.unwrap();
        drop(write_tx);

        let mut sent = Vec::new();
        while let Some(f) = write_rx.recv().await {
            sent.push(f);
        }

        assert!(
            !sent.iter().any(|f| matches!(f, Frame::ServerEvent(e) if e.event_name == "error")),
            "the raw internal error record must never be replayed as a ServerEvent: {sent:?}"
        );
        assert!(
            !sent.iter().any(|f| matches!(f, Frame::RequestComplete(_))),
            "a Failed request must not ALSO get a RequestComplete -- exactly one terminal \
             frame, the reconstructed RequestError: {sent:?}"
        );

        let error_frames: Vec<&RequestError> = sent
            .iter()
            .filter_map(|f| match f {
                Frame::RequestError(e) => Some(e),
                _ => None,
            })
            .collect();
        assert_eq!(error_frames.len(), 1, "expected exactly one RequestError: {sent:?}");
        let e = error_frames[0];
        assert_eq!(e.status_code, Some(529));
        assert_eq!(e.message, "Overloaded");
        assert_eq!(e.server_seq, error_seq);
        assert!(e.retryable, "529 falls in the 500-599 retryable range, matching upstream::run's own rule");

        // The content_block_delta before the error must still replay
        // normally -- only the raw error record is suppressed.
        assert!(sent.iter().any(
            |f| matches!(f, Frame::ServerEvent(e) if e.event_name == "content_block_delta")
        ));
    }

    /// A status outside the retryable set (401/429/500-599) reconstructs as
    /// `retryable: false`, matching `upstream::run`'s own rule for a live
    /// non-2xx failure.
    #[tokio::test]
    async fn a_replayed_non_retryable_status_reconstructs_as_not_retryable() {
        let log = EventLog::open_memory().await.unwrap();
        let id = RequestId::from_string("req_1".into());
        log.create_request(&id, "sha256:a", &vec![], "{}", "c").await.unwrap();
        let error_seq = log
            .append_event(&id, "error", &serde_json::json!({"status": 404, "body": "Not Found"}))
            .await
            .unwrap();
        log.mark_terminal(&id, TerminalStatus::Failed, error_seq, None).await.unwrap();

        let (write_tx, mut write_rx) = mpsc::channel::<Frame>(8);
        let r = ResumeRequest { request_id: id.clone(), last_seen_server_seq: 0 };
        handle_resume(&log, r, &write_tx, || async {}).await.unwrap();
        drop(write_tx);

        let mut sent = Vec::new();
        while let Some(f) = write_rx.recv().await {
            sent.push(f);
        }
        let error_frames: Vec<&RequestError> = sent
            .iter()
            .filter_map(|f| match f {
                Frame::RequestError(e) => Some(e),
                _ => None,
            })
            .collect();
        assert_eq!(error_frames.len(), 1);
        assert_eq!(error_frames[0].status_code, Some(404));
        assert!(!error_frames[0].retryable, "404 is not in the retryable set");
    }

    /// Re-review regression: a GENUINE Anthropic in-stream `event: error`
    /// block -- `upstream::parse_sse_block` gives it the exact same
    /// `event_name == "error"` a relay-internal record has, but its payload
    /// is Anthropic's own shape (`{"type": "error", "error": {...}}`), not
    /// either of the two internal ones -- must still be replayed normally,
    /// even though the request goes on to complete. The original I3 fix
    /// suppressed by name alone and would have silently dropped this: the
    /// client would see the preceding content, then a clean completion, with
    /// the error simply gone -- exactly the asymmetry (correct live,
    /// silently wrong on replay) I3 exists to eliminate, reopened by I3's
    /// own first fix.
    #[tokio::test]
    async fn a_genuine_anthropic_error_event_is_not_suppressed_on_replay() {
        let log = EventLog::open_memory().await.unwrap();
        let id = RequestId::from_string("req_1".into());
        log.create_request(&id, "sha256:a", &vec![], "{}", "c").await.unwrap();
        log.append_event(&id, "content_block_delta", &serde_json::json!({"index": 0}))
            .await
            .unwrap();
        // Anthropic's real error shape -- note: no top-level "message", no
        // top-level "status"/"body", so it cannot collide with either
        // relay-internal shape `is_relay_internal_error_record` matches.
        log.append_event(
            &id,
            "error",
            &serde_json::json!({
                "type": "error",
                "error": {"type": "overloaded_error", "message": "Overloaded"}
            }),
        )
        .await
        .unwrap();
        let stop_seq = log
            .append_event(&id, "message_stop", &serde_json::json!({"type": "message_stop"}))
            .await
            .unwrap();
        // The request still completed normally -- Anthropic sent an error
        // event but the stream itself ended cleanly, exactly the case
        // `upstream::run`'s own loop treats as `Completed`, not `Failed`.
        log.mark_terminal(&id, TerminalStatus::Completed, stop_seq, None).await.unwrap();

        let (write_tx, mut write_rx) = mpsc::channel::<Frame>(8);
        let r = ResumeRequest { request_id: id.clone(), last_seen_server_seq: 0 };
        handle_resume(&log, r, &write_tx, || async {}).await.unwrap();
        drop(write_tx);

        let mut sent = Vec::new();
        while let Some(f) = write_rx.recv().await {
            sent.push(f);
        }

        let error_events: Vec<&moshllm_proto::ServerEvent> = sent
            .iter()
            .filter_map(|f| match f {
                Frame::ServerEvent(e) if e.event_name == "error" => Some(e),
                _ => None,
            })
            .collect();
        assert_eq!(
            error_events.len(),
            1,
            "a genuine Anthropic error event must still be replayed, not silently dropped: {sent:?}"
        );
        assert_eq!(error_events[0].event_data["type"], "error");
        assert_eq!(error_events[0].event_data["error"]["message"], "Overloaded");

        assert!(
            sent.iter()
                .any(|f| matches!(f, Frame::RequestComplete(c) if c.status == TerminalStatus::Completed)),
            "a Completed terminal status must still send RequestComplete, not RequestError: {sent:?}"
        );
        assert!(!sent.iter().any(|f| matches!(f, Frame::RequestError(_))));
    }

    /// The message-only shape (open failure, mid-stream read error, append
    /// failure) reconstructs with no `status_code` and is treated as
    /// retryable, matching what `upstream::run` itself sends live for those
    /// three paths.
    #[tokio::test]
    async fn a_replayed_message_only_failure_reconstructs_as_retryable_with_no_status() {
        let log = EventLog::open_memory().await.unwrap();
        let id = RequestId::from_string("req_1".into());
        log.create_request(&id, "sha256:a", &vec![], "{}", "c").await.unwrap();
        let error_seq = log
            .append_event(&id, "error", &serde_json::json!({"message": "connection reset"}))
            .await
            .unwrap();
        log.mark_terminal(&id, TerminalStatus::Failed, error_seq, None).await.unwrap();

        let (write_tx, mut write_rx) = mpsc::channel::<Frame>(8);
        let r = ResumeRequest { request_id: id.clone(), last_seen_server_seq: 0 };
        handle_resume(&log, r, &write_tx, || async {}).await.unwrap();
        drop(write_tx);

        let mut sent = Vec::new();
        while let Some(f) = write_rx.recv().await {
            sent.push(f);
        }
        let error_frames: Vec<&RequestError> = sent
            .iter()
            .filter_map(|f| match f {
                Frame::RequestError(e) => Some(e),
                _ => None,
            })
            .collect();
        assert_eq!(error_frames.len(), 1, "expected exactly one RequestError: {sent:?}");
        assert_eq!(error_frames[0].status_code, None);
        assert_eq!(error_frames[0].message, "connection reset");
        assert!(error_frames[0].retryable, "no status_code defaults to retryable");
    }

    /// A `Completed`/`Canceled` replay is unaffected by the I3 fix -- it
    /// still gets a plain `RequestComplete`, not a `RequestError`.
    #[tokio::test]
    async fn a_replayed_completion_still_sends_request_complete() {
        let log = EventLog::open_memory().await.unwrap();
        let id = RequestId::from_string("req_1".into());
        log.create_request(&id, "sha256:a", &vec![], "{}", "c").await.unwrap();
        let seq = log
            .append_event(&id, "message_stop", &serde_json::json!({"type": "message_stop"}))
            .await
            .unwrap();
        log.mark_terminal(&id, TerminalStatus::Completed, seq, None).await.unwrap();

        let (write_tx, mut write_rx) = mpsc::channel::<Frame>(8);
        let r = ResumeRequest { request_id: id.clone(), last_seen_server_seq: 0 };
        handle_resume(&log, r, &write_tx, || async {}).await.unwrap();
        drop(write_tx);

        let mut sent = Vec::new();
        while let Some(f) = write_rx.recv().await {
            sent.push(f);
        }
        assert!(sent.iter().any(|f| matches!(f, Frame::RequestComplete(c) if c.status == TerminalStatus::Completed)));
        assert!(!sent.iter().any(|f| matches!(f, Frame::RequestError(_))));
    }

    // -- I5 (final review): AlreadyExists must replay, not bare-ack --------

    /// A duplicate `start_request` for a request the relay already created
    /// (`CreateOutcome::AlreadyExists`) must replay everything logged so
    /// far, not just send a bare `RequestAck`. Exercised directly against
    /// `EventLog` + `handle_resume` (the function `AlreadyExists` now calls
    /// with `last_seen_server_seq: 0`), since that call is what fixes the
    /// bug -- the full frame-loop wiring around `create_request`'s dispatch
    /// is exercised by `tests/outage.rs`'s
    /// `no_duplicate_upstream_request_when_start_request_is_retried`, which
    /// this test complements rather than duplicates (that test asserts
    /// `CreateOutcome` shape; this one asserts what actually gets replayed).
    #[tokio::test]
    async fn already_exists_replays_from_the_start_not_just_a_bare_ack() {
        let log = EventLog::open_memory().await.unwrap();
        let id = RequestId::from_string("req_1".into());
        log.create_request(&id, "sha256:a", &vec![], "{}", "c").await.unwrap();
        log.append_event(&id, "content_block_delta", &serde_json::json!({"index": 0}))
            .await
            .unwrap();
        log.append_event(&id, "content_block_delta", &serde_json::json!({"index": 1}))
            .await
            .unwrap();

        // A gateway retry whose local Router entry is brand new (cursor 0,
        // per `Router::register`) -- exactly what `AlreadyExists`'s arm in
        // `run_frame_loop` now triggers via `handle_resume(..., last_seen_server_seq: 0)`.
        let (write_tx, mut write_rx) = mpsc::channel::<Frame>(8);
        let r = ResumeRequest { request_id: id.clone(), last_seen_server_seq: 0 };
        handle_resume(&log, r, &write_tx, || async {}).await.unwrap();
        drop(write_tx);

        let mut sent = Vec::new();
        while let Some(f) = write_rx.recv().await {
            sent.push(f);
        }
        let seqs: Vec<u64> = sent
            .iter()
            .filter_map(|f| match f {
                Frame::ServerEvent(e) => Some(e.server_seq),
                _ => None,
            })
            .collect();
        assert_eq!(
            seqs,
            vec![1, 2],
            "a retried start_request must replay events 1..N, not silently skip them: {sent:?}"
        );
    }
}

use crate::relay::eventlog::{CreateOutcome, EventLog};
use crate::relay::ws::{send, RelayState};
use axum::extract::ws::{Message, WebSocket};
use futures_util::StreamExt;
use moshllm_proto::{Frame, PingPong, RequestAck, RequestComplete, RequestId, ResumeRequest};
use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

type Sink = futures_util::stream::SplitSink<WebSocket, Message>;
type Stream = futures_util::stream::SplitStream<WebSocket>;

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
    // Reconstructing the original `RequestError` isn't possible here -- its
    // `source`/`retryable`/`status_code` fields aren't persisted -- but the
    // error's content was already logged as a plain `error` event and just
    // replayed above, so resending `RequestComplete` for *any* terminal
    // status (not only `Completed`) is enough to stop the client's stream
    // from hanging forever without losing that content.
    if let Some(terminal) = terminal {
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

    Ok(())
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
/// ## The old-connection/new-connection overlap window
///
/// A reconnecting gateway's new `run_frame_loop` blocks on `out_rx_arc.lock()`
/// until the previous connection's loop returns and drops its `MutexGuard`.
/// That return happens the moment this loop's own `stream.next()` learns the
/// WebSocket read side is gone (the `break` below) or a write fails outright
/// (the `?` paths) -- the same signal this code already used, pre-fix, to
/// detect disconnection. So a reconnecting gateway is blocked for no longer
/// than the previous connection already took to notice it was gone, which is
/// on the order of the read side observing EOF/close, not an additional
/// delay this fix introduces. If the underlying transport never signals
/// closure at all (a true network black hole with no RST, no FIN), the old
/// loop would never return and the new one would block indefinitely on the
/// lock -- but that is a pre-existing limit of TCP failure detection common
/// to any design here, not something specific to this one.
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
    let out_rx_arc = state.out_rx.clone();
    let mut out_rx = out_rx_arc.lock().await;

    // Advertise that a connection is now attached and actually draining
    // `out_rx`, so `upstream::forward_or_drop` can distinguish "nobody's
    // here; a future resume will replay it" (safe to drop under
    // backpressure) from "someone's here and behind" (not safe -- no resume
    // is coming to recover a frame dropped in that case). See
    // `RelayState::out_attached`'s doc comment.
    state.out_attached.store(true, Ordering::Relaxed);
    let _attached = AttachedGuard(state.out_attached.clone());

    // Upstream tasks report their own completion here so `tasks` reflects
    // only genuinely active requests instead of growing for the life of the
    // session.
    let (done_tx, mut done_rx) = mpsc::channel::<RequestId>(4096);

    let mut tasks: HashMap<RequestId, JoinHandle<()>> = HashMap::new();

    let write_err = || anyhow::anyhow!("gateway writer task closed");

    loop {
        tokio::select! {
            outbound = out_rx.recv() => match outbound {
                Some(frame) => write_tx.send(frame).await.map_err(|_| write_err())?,
                None => return Ok(()),
            },
            finished = done_rx.recv() => {
                if let Some(id) = finished {
                    tasks.remove(&id);
                }
            }
            inbound = stream.next() => {
                let Some(msg) = inbound else { break };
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
                                    request_id: id,
                                    accepted: true,
                                    next_server_seq,
                                    conflict: None,
                                })).await.map_err(|_| write_err())?;
                            }
                            CreateOutcome::Created => {
                                write_tx.send(Frame::RequestAck(RequestAck {
                                    request_id: id.clone(),
                                    accepted: true,
                                    next_server_seq: 1,
                                    conflict: None,
                                })).await.map_err(|_| write_err())?;
                                let upstream_id = id.clone();
                                let done_tx = done_tx.clone();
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
                                    // Best-effort: if the frame loop is gone,
                                    // there is nothing left to clean up.
                                    let _ = done_tx.send(upstream_id).await;
                                });
                                tasks.insert(id, handle);
                            }
                        }
                    }

                    Frame::ResumeRequest(r) => {
                        handle_resume(&state.log, r, &write_tx, || async {}).await?;
                    }

                    Frame::CancelRequest(c) => {
                        if let Some(h) = tasks.remove(&c.request_id) {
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
    let _ = writer;
    tracing::info!(%client_id, active = tasks.len(), "gateway detached; upstream tasks continue");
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
}

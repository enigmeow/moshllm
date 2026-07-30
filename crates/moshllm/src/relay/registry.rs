use crate::relay::eventlog::CreateOutcome;
use crate::relay::ws::{send, RelayState};
use axum::extract::ws::{Message, WebSocket};
use futures_util::StreamExt;
use moshllm_proto::{Frame, PingPong, RequestAck, RequestComplete, RequestId};
use std::collections::HashMap;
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
                        let events = state
                            .log
                            .events_after(&r.request_id, r.last_seen_server_seq)
                            .await?;
                        tracing::info!(
                            request_id = %r.request_id,
                            from = r.last_seen_server_seq,
                            count = events.len(),
                            "replaying"
                        );
                        for e in events {
                            write_tx.send(Frame::ServerEvent(e)).await.map_err(|_| write_err())?;
                        }

                        // Self-healing for terminal frames. `RequestComplete`/
                        // `RequestError` are each sent exactly once, live, by
                        // `upstream::run` when the request finishes -- and,
                        // like any other frame, can be lost in the narrow
                        // window where a connection's hold on `out_rx`
                        // changes hands (see this function's doc comment).
                        // Unlike a `ServerEvent`, there is no automatic
                        // replay of that specific frame: `events_after` only
                        // returns logged SSE events, and `gateway::inbound`
                        // only issues `ResumeRequest` once per reconnect, so
                        // nothing else would ever ask again. Reconstructing
                        // the original `RequestError` isn't possible here --
                        // its `source`/`retryable`/`status_code` fields
                        // aren't persisted -- but the error's content was
                        // already logged as a plain `error` event and just
                        // replayed above, so resending `RequestComplete` for
                        // *any* terminal status (not only `Completed`) is
                        // enough to stop the client's stream from hanging
                        // forever without losing that content.
                        if let Some(terminal) = state.log.terminal_status(&r.request_id).await? {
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
    use std::time::Duration;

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

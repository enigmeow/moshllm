use crate::relay::eventlog::CreateOutcome;
use crate::relay::ws::{send, RelayState};
use axum::extract::ws::{Message, WebSocket};
use futures_util::StreamExt;
use moshllm_proto::{Frame, PingPong, RequestAck, RequestId};
use std::collections::HashMap;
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

pub async fn run_frame_loop(
    sink: Sink,
    mut stream: Stream,
    state: RelayState,
    client_id: String,
) -> anyhow::Result<()> {
    // Every upstream task forwards frames through this one channel, which the
    // loop below drains. One WebSocket, many request_ids.
    let (out_tx, mut out_rx) = mpsc::channel::<Frame>(4096);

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
                                let handle = tokio::spawn(async move {
                                    crate::relay::upstream::run(
                                        upstream_id.clone(),
                                        req.path,
                                        req.body.to_string(),
                                        req.headers,
                                        Some(req.upstream_credential),
                                        log,
                                        out_tx,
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
    // drain and exit on its own; we don't wait for it.
    drop(write_tx);
    let _ = writer;
    tracing::info!(%client_id, active = tasks.len(), "gateway detached; upstream tasks continue");
    Ok(())
}

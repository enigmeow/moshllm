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

pub async fn run_frame_loop(
    mut sink: Sink,
    mut stream: Stream,
    state: RelayState,
    client_id: String,
) -> anyhow::Result<()> {
    // Every upstream task forwards frames through this one channel, which the
    // loop below drains. One WebSocket, many request_ids.
    let (out_tx, mut out_rx) = mpsc::channel::<Frame>(4096);
    let mut tasks: HashMap<RequestId, JoinHandle<()>> = HashMap::new();

    loop {
        tokio::select! {
            outbound = out_rx.recv() => match outbound {
                Some(frame) => send(&mut sink, &frame).await?,
                None => return Ok(()),
            },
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
                                send(&mut sink, &Frame::RequestAck(RequestAck {
                                    request_id: id,
                                    accepted: false,
                                    next_server_seq: 0,
                                    conflict: Some(format!(
                                        "body_hash mismatch: existing {existing_body_hash}"
                                    )),
                                })).await?;
                            }
                            CreateOutcome::AlreadyExists { next_server_seq } => {
                                // A retry. Do NOT open a second upstream request.
                                tracing::info!(%id, "start_request retry; not re-opening upstream");
                                send(&mut sink, &Frame::RequestAck(RequestAck {
                                    request_id: id,
                                    accepted: true,
                                    next_server_seq,
                                    conflict: None,
                                })).await?;
                            }
                            CreateOutcome::Created => {
                                send(&mut sink, &Frame::RequestAck(RequestAck {
                                    request_id: id.clone(),
                                    accepted: true,
                                    next_server_seq: 1,
                                    conflict: None,
                                })).await?;
                                let handle = tokio::spawn(crate::relay::upstream::run(
                                    id.clone(),
                                    req.path,
                                    req.body.to_string(),
                                    req.headers,
                                    Some(req.upstream_credential),
                                    state.log.clone(),
                                    out_tx.clone(),
                                ));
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
                            send(&mut sink, &Frame::ServerEvent(e)).await?;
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

                    Frame::Ping(p) => send(&mut sink, &Frame::Pong(PingPong { nonce: p.nonce })).await?,

                    other => tracing::debug!("relay ignoring {other:?}"),
                }
            }
        }
    }

    // The gateway disconnected. Deliberately do NOT abort the upstream tasks:
    // holding those Anthropic streams open through a client-side outage is the
    // entire purpose of the relay.
    tracing::info!(%client_id, active = tasks.len(), "gateway detached; upstream tasks continue");
    Ok(())
}

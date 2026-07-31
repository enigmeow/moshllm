use crate::config::Config;
use crate::gateway::journal::Journal;
use crate::gateway::link::LinkHandle;
use crate::gateway::router::Router;
use crate::gateway::sse;
use moshllm_proto::{Frame, ResumeRequest, StartRequest};
use std::sync::Arc;
use tokio::sync::{mpsc, watch};

/// Map an upstream HTTP status to the Anthropic error `type` string Claude Code
/// expects in an in-stream error event.
pub fn error_kind_for(status: Option<u16>) -> &'static str {
    match status {
        Some(401) => "authentication_error",
        Some(403) => "permission_error",
        Some(404) => "not_found_error",
        Some(413) => "request_too_large",
        Some(429) => "rate_limit_error",
        Some(529) => "overloaded_error",
        Some(400) => "invalid_request_error",
        _ => "api_error",
    }
}

/// Pure dedup decision for an inbound `ServerEvent`. The relay can replay an
/// event this gateway already emitted -- on reconnect it replays from its log
/// in response to `resume_request` while the upstream task for the same
/// `request_id` may still be forwarding live events, and the two can
/// interleave. Discard anything at or below the cursor rather than emitting
/// it a second time; §17.4 requires replay with no gaps or duplicates.
fn should_emit(server_seq: u64, last_emitted: u64) -> bool {
    server_seq > last_emitted
}

pub fn spawn(
    cfg: Config,
    journal: Arc<Journal>,
    streams: Router,
    link: LinkHandle,
    mut inbound: mpsc::Receiver<Frame>,
    mut connected: watch::Receiver<bool>,
) {
    // Apply inbound frames to local streams.
    {
        let journal = journal.clone();
        let streams = streams.clone();
        tokio::spawn(async move {
            while let Some(frame) = inbound.recv().await {
                match frame {
                    Frame::ServerEvent(e) => {
                        let last_emitted = streams.last_emitted(&e.request_id).unwrap_or(0);
                        if !should_emit(e.server_seq, last_emitted) {
                            tracing::debug!(
                                request_id = %e.request_id,
                                server_seq = e.server_seq,
                                last_emitted,
                                "discarding duplicate replayed event"
                            );
                            continue;
                        }

                        let chunk = sse::encode_event(&e.event_name, &e.event_data);
                        if streams.emit(&e.request_id, chunk) {
                            streams.set_last_emitted(&e.request_id, e.server_seq);
                            let _ = journal
                                .set_last_emitted(&e.request_id, e.server_seq)
                                .await;
                        } else {
                            // Slow or vanished reader. Keep draining the link so
                            // unrelated streams are unaffected (§17.12); the
                            // journal cursor is left behind so a later resume
                            // re-fetches from the last chunk we actually wrote.
                            tracing::warn!(
                                request_id = %e.request_id,
                                seq = e.server_seq,
                                "dropping event; local reader is not keeping up"
                            );
                        }
                    }

                    Frame::RequestComplete(c) => {
                        // Re-review fix (I2 follow-up): `mark_terminal`
                        // failing here is not just a lost status update --
                        // it means this row never leaves `load_active`
                        // (every future reconnect re-dispatches it) and
                        // never becomes eligible for `purge_expired` (a
                        // privacy control silently disabled). A schema
                        // mismatch is exactly the kind of failure that would
                        // hit EVERY call here identically and previously had
                        // no operator-visible signal at all (`let _ =`).
                        if let Err(e) =
                            journal.mark_terminal(&c.request_id, c.status.as_str()).await
                        {
                            tracing::warn!(
                                request_id = %c.request_id, error = %e,
                                "failed to mark request terminal in the gateway journal -- \
                                 it will remain in load_active and never be purged"
                            );
                        }
                        streams.unregister(&c.request_id);
                        tracing::info!(request_id = %c.request_id, "request complete");
                    }

                    Frame::RequestError(e) => {
                        let kind = error_kind_for(e.status_code);
                        // Headers are already sent, so this MUST be in-stream.
                        streams.emit(
                            &e.request_id,
                            sse::anthropic_error_event(&e.message, kind),
                        );
                        // See the identical comment on the RequestComplete
                        // arm above.
                        if let Err(err) = journal.mark_terminal(&e.request_id, "failed").await {
                            tracing::warn!(
                                request_id = %e.request_id, error = %err,
                                "failed to mark request terminal in the gateway journal -- \
                                 it will remain in load_active and never be purged"
                            );
                        }
                        streams.unregister(&e.request_id);
                        tracing::warn!(
                            request_id = %e.request_id,
                            status = ?e.status_code,
                            kind,
                            "request failed"
                        );
                    }

                    Frame::RequestAck(a) => {
                        if !a.accepted {
                            let msg = a
                                .conflict
                                .unwrap_or_else(|| "relay rejected the request".into());
                            streams.emit(
                                &a.request_id,
                                sse::anthropic_error_event(&msg, "invalid_request_error"),
                            );
                            streams.unregister(&a.request_id);
                        } else {
                            let _ = journal.mark_sent_upstream(&a.request_id).await;
                        }
                    }

                    other => tracing::debug!("gateway ignoring {other:?}"),
                }
            }
        });
    }

    // On every transition to connected: resume active streams and dispatch any
    // requests that were accepted while the link was down.
    tokio::spawn(async move {
        loop {
            if connected.changed().await.is_err() {
                return;
            }
            if !*connected.borrow() {
                tracing::warn!("link down; local streams switch to ping-only");
                continue;
            }

            let active = match journal.load_active().await {
                Ok(a) => a,
                Err(e) => {
                    tracing::error!(error = %e, "cannot load active requests");
                    continue;
                }
            };
            tracing::info!(count = active.len(), "link up; reconciling active requests");

            for r in active {
                // A request Claude Code has already abandoned should never be
                // sent — the local-only cancel path (Task 15) removed it from the
                // journal, so anything still here has a live reader or is
                // awaiting one.
                if r.sent_upstream {
                    let from = streams
                        .last_emitted(&r.request_id)
                        .unwrap_or(r.last_emitted_server_seq);
                    link.send(Frame::ResumeRequest(ResumeRequest {
                        request_id: r.request_id.clone(),
                        last_seen_server_seq: from,
                    }));
                    tracing::info!(request_id = %r.request_id, from, "resuming");
                } else {
                    let credential = streams.credential(&r.request_id).unwrap_or_else(|| {
                        moshllm_proto::Credential::new("Bearer".into(), String::new())
                    });
                    link.send(Frame::StartRequest(StartRequest {
                        request_id: r.request_id.clone(),
                        claude_code_session_id: r.session_id.clone(),
                        agent_id: r.agent_id.clone(),
                        parent_agent_id: r.parent_agent_id.clone(),
                        client_seq: 1,
                        method: r.method.clone(),
                        path: r.path.clone(),
                        headers: r.headers.clone(),
                        body_hash: r.body_hash.clone(),
                        body: serde_json::from_str(&r.body).unwrap_or(serde_json::Value::Null),
                        upstream_credential: credential,
                    }));
                    tracing::info!(request_id = %r.request_id, "dispatching queued request");
                }
            }

            // Flush cancellations recorded while offline.
            if let Ok(pending) = journal.pending_cancels().await {
                for (id, reason) in pending {
                    link.send(Frame::CancelRequest(moshllm_proto::CancelRequest {
                        request_id: id.clone(),
                        client_seq: 2,
                        reason,
                    }));
                    let _ = journal.clear_cancel(&id).await;
                }
            }

            let _ = &cfg;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_upstream_statuses_to_anthropic_error_types() {
        assert_eq!(error_kind_for(Some(401)), "authentication_error");
        assert_eq!(error_kind_for(Some(403)), "permission_error");
        assert_eq!(error_kind_for(Some(404)), "not_found_error");
        assert_eq!(error_kind_for(Some(429)), "rate_limit_error");
        assert_eq!(error_kind_for(Some(500)), "api_error");
        assert_eq!(error_kind_for(Some(529)), "overloaded_error");
    }

    #[test]
    fn unknown_and_absent_statuses_fall_back_to_api_error() {
        assert_eq!(error_kind_for(Some(418)), "api_error");
        assert_eq!(error_kind_for(None), "api_error");
    }

    #[test]
    fn a_401_is_surfaced_as_an_auth_error_not_a_transport_error() {
        // Claude Code must recognise this as a credential problem so it
        // refreshes its token rather than retrying with the expired one.
        assert_eq!(error_kind_for(Some(401)), "authentication_error");
    }

    // -- should_emit (ServerEvent dedup) --------------------------------
    //
    // The relay replays from its log in response to `resume_request` while
    // the upstream task for the same `request_id` may still be forwarding
    // live events, so the same `server_seq` can arrive twice. These tests
    // pin the comparison so a regression to `<` (off-by-one: would re-emit
    // the exact seq already emitted) or swapped operands (would invert the
    // whole rule) fails loudly.

    #[test]
    fn first_event_of_a_request_is_emitted() {
        // Router::register starts last_emitted_server_seq at 0, and the relay's
        // eventlog assigns server_seq starting at 1 (MAX(server_seq) over no
        // rows is NULL -> unwrap_or(0) + 1). So the first real event is
        // (server_seq=1, last_emitted=0): 1 > 0 is true, it passes.
        assert!(should_emit(1, 0));
    }

    #[test]
    fn a_seq_at_or_below_the_cursor_is_discarded() {
        assert!(!should_emit(5, 5), "exact repeat of the last-emitted seq must be dropped");
        assert!(!should_emit(4, 5), "a seq behind the cursor must be dropped");
    }

    #[test]
    fn a_seq_strictly_ahead_of_the_cursor_is_emitted() {
        assert!(should_emit(6, 5));
    }

    #[test]
    fn boundary_is_le_not_lt() {
        // Would fail if the implementation used `server_seq < last_emitted`
        // instead of `<=` (i.e. `server_seq > last_emitted` instead of `>=`):
        // a `<` variant would let the exact duplicate (server_seq ==
        // last_emitted) back through.
        assert!(!should_emit(5, 5));
    }

    #[test]
    fn operands_are_not_swapped() {
        // Would fail if the comparison were accidentally inverted
        // (`last_emitted > server_seq` instead of `server_seq > last_emitted`):
        // a fresh, in-order event would be wrongly discarded.
        assert!(should_emit(2, 1));
        assert!(!should_emit(1, 2));
    }
}

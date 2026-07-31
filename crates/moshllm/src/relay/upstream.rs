use crate::relay::eventlog::EventLog;
use futures_util::StreamExt;
use moshllm_proto::{
    Credential, Frame, Headers, RequestComplete, RequestError, RequestId, ServerEvent,
    TerminalStatus,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::mpsc;

pub fn anthropic_base() -> String {
    std::env::var("MOSHLLM_ANTHROPIC_BASE")
        .unwrap_or_else(|_| "https://api.anthropic.com".to_string())
}

/// Parse one SSE block (the text between blank-line separators) into an event
/// name and its JSON payload. Returns None for comment-only/empty blocks (no
/// `data:` line — comments and heartbeats, expected) and for blocks that had
/// a `data:` line but still failed to parse or lacked a usable name
/// (anomalous). The caller skips both cases rather than tearing down the
/// stream, but only logs the latter — see `has_non_empty_data_line` in `run`.
pub fn parse_sse_block(block: &str) -> Option<(String, serde_json::Value)> {
    let mut name: Option<String> = None;
    let mut data = String::new();
    for line in block.lines() {
        if let Some(rest) = line.strip_prefix("event:") {
            name = Some(rest.trim().to_string());
        } else if let Some(rest) = line.strip_prefix("data:") {
            data.push_str(rest.trim_start());
        }
    }
    if data.is_empty() {
        return None;
    }
    let value: serde_json::Value = serde_json::from_str(&data).ok()?;
    let name = name.or_else(|| value.get("type")?.as_str().map(|s| s.to_string()))?;
    Some((name, value))
}

/// Enqueue `frame` for live delivery, or drop it, depending on whether a
/// gateway connection is actually attached right now (`attached`, a clone of
/// `RelayState::out_attached`; see its doc comment for the full argument).
///
/// - Nobody attached (mid-outage) and the channel is full: drop it. It was
///   already durably logged before this call (every call site here persists
///   first), so the moment a gateway reconnects, `ResumeRequest`'s replay
///   picks it up from the log regardless. Blocking instead would stall this
///   task's Anthropic read loop for the rest of the outage -- the opposite
///   of the relay's entire purpose, which is to keep reading through one.
/// - Someone attached and the channel is still full: that is a live,
///   connected forwarder genuinely behind, not an absent one. There is no
///   future resume coming to recover a frame dropped in that case -- a
///   resume only fires on the *next* reconnect, not because delivery is
///   merely slow while nominally still connected -- so this blocks and
///   waits for room, matching the channel's original backpressure behavior.
///
/// `attached` is advisory (see `RelayState::out_attached`): it can be stale
/// by a few instructions in either direction without affecting correctness,
/// only which of the two safe behaviors above gets picked.
async fn forward_or_drop(
    out: &mpsc::Sender<Frame>,
    attached: &Arc<AtomicBool>,
    id: &RequestId,
    frame: Frame,
) {
    match out.try_send(frame) {
        Ok(()) => {}
        Err(mpsc::error::TrySendError::Closed(_)) => {
            tracing::debug!(%id, "gateway detached; continuing to record");
        }
        Err(mpsc::error::TrySendError::Full(frame)) => {
            if attached.load(Ordering::Relaxed) {
                if out.send(frame).await.is_err() {
                    tracing::debug!(%id, "gateway detached; continuing to record");
                }
            } else {
                tracing::debug!(
                    %id,
                    "out channel backlog full with no gateway attached; dropping the \
                     live-forward copy (already durably logged; will be replayed on resume)"
                );
            }
        }
    }
}

/// Open the real Anthropic request and pump its SSE events into the log and out
/// to the gateway. Terminal outcome is always signalled exactly once.
#[allow(clippy::too_many_arguments)]
pub async fn run(
    id: RequestId,
    path: String,
    body: String,
    headers: Headers,
    credential: Option<Credential>,
    log: Arc<EventLog>,
    out: mpsc::Sender<Frame>,
    attached: Arc<AtomicBool>,
) {
    let url = format!("{}{}", anthropic_base(), path);
    let client = reqwest::Client::new();
    let mut req = client.post(&url).body(body);
    for (k, v) in &headers {
        req = req.header(k, v);
    }
    // The credential is attached here and nowhere else. It is not logged.
    if let Some(c) = &credential {
        req = match c.scheme() {
            "x-api-key" => req.header("x-api-key", c.expose()),
            scheme => req.header("authorization", format!("{scheme} {}", c.expose())),
        };
    }

    let resp = match req.send().await {
        Ok(r) => r,
        Err(e) => {
            let seq = log
                .append_event(&id, "error", &serde_json::json!({"message": e.to_string()}))
                .await
                .unwrap_or(0);
            // `registry.rs::handle_resume` relies on `mark_terminal` for a
            // request never running until every `append_event` call on this
            // path has already been awaited -- see its own doc comment for
            // why. The `append_event` just above is this path's only one and
            // has already resolved, so this call preserves that invariant.
            let _ = log.mark_terminal(&id, TerminalStatus::Failed, seq, None).await;
            let _ = out
                .send(Frame::RequestError(RequestError {
                    request_id: id,
                    server_seq: seq,
                    source: "relay".into(),
                    retryable: true,
                    status_code: None,
                    message: e.to_string(),
                }))
                .await;
            return;
        }
    };

    let status = resp.status();
    if !status.is_success() {
        let text = resp.text().await.unwrap_or_default();
        let seq = log
            .append_event(
                &id,
                "error",
                &serde_json::json!({"status": status.as_u16(), "body": text}),
            )
            .await
            .unwrap_or(0);
        // Same invariant as the connect-failure path above: this path's only
        // `append_event` (just above) has already been awaited, so
        // `handle_resume`'s reliance on `mark_terminal` running only after
        // every append on this path holds here too.
        let _ = log.mark_terminal(&id, TerminalStatus::Failed, seq, None).await;
        let _ = out
            .send(Frame::RequestError(RequestError {
                request_id: id,
                server_seq: seq,
                source: "anthropic".into(),
                // 401 is retryable only after Claude Code refreshes its token.
                retryable: matches!(status.as_u16(), 401 | 429 | 500..=599),
                status_code: Some(status.as_u16()),
                message: text,
            }))
            .await;
        return;
    }

    let mut stream = resp.bytes_stream();
    let mut buf = String::new();
    let mut last_seq = 0u64;
    let mut message_id: Option<String> = None;

    while let Some(chunk) = stream.next().await {
        let bytes = match chunk {
            Ok(b) => b,
            Err(e) => {
                // A read error mid-stream is a genuine failure, not a normal
                // end of stream — the response may be truncated. Reporting it
                // as `Completed` would hand Claude Code data it cannot trust
                // as complete, so report a retryable failure instead, exactly
                // once, and stop. This also covers a partial trailing block
                // left in `buf`: it is discarded, but the caller now learns
                // the stream ended abnormally rather than being told it
                // finished cleanly.
                let seq = log
                    .append_event(&id, "error", &serde_json::json!({"message": e.to_string()}))
                    .await
                    .unwrap_or(last_seq);
                // Same invariant as the two terminal paths above: every
                // content event this request will ever have was appended and
                // awaited in a prior loop iteration before `stream.next()`
                // ever returned this error, and this path's own "error"
                // event append just above has also already resolved --
                // `handle_resume` (registry.rs) depends on that ordering.
                let _ = log
                    .mark_terminal(&id, TerminalStatus::Failed, seq, message_id.as_deref())
                    .await;
                let _ = out
                    .send(Frame::RequestError(RequestError {
                        request_id: id,
                        server_seq: seq,
                        source: "anthropic".into(),
                        retryable: true,
                        status_code: None,
                        message: e.to_string(),
                    }))
                    .await;
                return;
            }
        };
        buf.push_str(&String::from_utf8_lossy(&bytes));

        while let Some(idx) = buf.find("\n\n") {
            let block: String = buf.drain(..idx + 2).collect();
            let trimmed = block.trim_end();
            let Some((name, data)) = parse_sse_block(trimmed) else {
                // Comments and heartbeats have no non-empty `data:` line and
                // are expected; stay silent — logging every heartbeat would
                // be noise. A block that did carry data but still failed to
                // parse is anomalous, so it is worth a log: `warn`, with a
                // short excerpt of the (credential-free — this is event
                // payload, never headers or the credential) block for
                // diagnosis.
                if has_non_empty_data_line(trimmed) {
                    let excerpt: String = trimmed.chars().take(200).collect();
                    tracing::warn!(%id, excerpt = %excerpt, "unparseable SSE block; skipping");
                }
                continue;
            };

            if name == "message_start" {
                message_id = data
                    .get("message")
                    .and_then(|m| m.get("id"))
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string());
            }

            // Persist BEFORE forwarding, so a relay that forwards an event it
            // cannot replay is impossible.
            match log.append_event(&id, &name, &data).await {
                Ok(seq) => {
                    last_seq = seq;
                    // See `forward_or_drop`'s doc comment: whether a full
                    // channel here is safe to drop from (nobody attached; a
                    // future resume replays from the log) or must be waited
                    // out (someone attached and behind; no resume is coming)
                    // depends on whether a gateway connection is currently
                    // attached, not on a fixed policy either way.
                    forward_or_drop(
                        &out,
                        &attached,
                        &id,
                        Frame::ServerEvent(ServerEvent {
                            request_id: id.clone(),
                            server_seq: seq,
                            event_name: name,
                            event_data: data,
                        }),
                    )
                    .await;
                }
                Err(e) => {
                    // Persist-before-forward means an append failure here is
                    // not recoverable in place: the event is neither
                    // recorded nor forwarded, and continuing the stream
                    // would leave a silent, unreplayable hole in the
                    // response. Treat it as terminal, exactly like the
                    // mid-stream read-error path above — record a best
                    // effort "error" event (falling back to `last_seq`, the
                    // last event that *did* persist, if even that fails),
                    // mark the request failed, and tell the client with a
                    // retryable error rather than silently dropping data.
                    tracing::error!(
                        %id,
                        error = %e,
                        "failed to append event; ending stream as a retryable failure instead of forwarding an unreplayable event"
                    );
                    let message = format!("failed to persist event: {e}");
                    let error_seq = log
                        .append_event(&id, "error", &serde_json::json!({"message": message}))
                        .await
                        .unwrap_or(last_seq);
                    // Same invariant as the other terminal paths in this
                    // function: this "error" event append (the failed one is
                    // never forwarded and never mistaken for having
                    // persisted -- see the `Err(e)` comment above) has
                    // already been awaited, so `handle_resume` (registry.rs)
                    // still sees `mark_terminal` run only after every event
                    // this request will ever have has committed.
                    let _ = log
                        .mark_terminal(&id, TerminalStatus::Failed, error_seq, message_id.as_deref())
                        .await;
                    let _ = out
                        .send(Frame::RequestError(RequestError {
                            request_id: id,
                            server_seq: error_seq,
                            source: "relay".into(),
                            retryable: true,
                            status_code: None,
                            message,
                        }))
                        .await;
                    return;
                }
            }
        }
    }

    // The normal-completion path: every content event was appended and
    // awaited inside the loop above (the last one via the `Ok(seq) =>` arm)
    // before the stream ever ran dry, so -- same invariant as this
    // function's other four terminal paths -- `handle_resume` (registry.rs)
    // sees `mark_terminal` run only after every event this request will
    // ever have has committed.
    let _ = log
        .mark_terminal(&id, TerminalStatus::Completed, last_seq, message_id.as_deref())
        .await;
    let _ = out
        .send(Frame::RequestComplete(RequestComplete {
            request_id: id,
            final_server_seq: last_seq,
            status: TerminalStatus::Completed,
            upstream_message_id: message_id,
        }))
        .await;
}

/// True if `block` has a `data:` line whose content (after the SSE-mandated
/// leading space) is non-empty. Mirrors the emptiness check inside
/// `parse_sse_block` so the caller can tell "no data at all" (a comment or
/// heartbeat) from "had data, still failed to parse" without re-parsing.
fn has_non_empty_data_line(block: &str) -> bool {
    block
        .lines()
        .filter_map(|l| l.strip_prefix("data:"))
        .any(|rest| !rest.trim_start().is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_a_normal_event_block() {
        let block = "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0}";
        let (name, data) = parse_sse_block(block).unwrap();
        assert_eq!(name, "content_block_delta");
        assert_eq!(data["index"], 0);
    }

    #[test]
    fn tolerates_no_space_after_colon() {
        let (name, _) = parse_sse_block("event:ping\ndata:{\"type\":\"ping\"}").unwrap();
        assert_eq!(name, "ping");
    }

    #[test]
    fn falls_back_to_the_data_type_field_when_event_is_absent() {
        let (name, _) = parse_sse_block("data: {\"type\":\"message_stop\"}").unwrap();
        assert_eq!(name, "message_stop", "Anthropic always sets type; use it as the name");
    }

    #[test]
    fn ignores_comment_only_blocks() {
        assert!(parse_sse_block(": heartbeat").is_none());
        assert!(parse_sse_block("").is_none());
    }

    #[test]
    fn rejects_a_block_with_unparseable_data() {
        assert!(parse_sse_block("event: x\ndata: {not json").is_none());
    }

    #[test]
    fn joins_multiline_data_fields() {
        let block = "event: x\ndata: {\"a\":\ndata: 1}";
        let (_, data) = parse_sse_block(block).unwrap();
        assert_eq!(data["a"], 1);
    }

    #[test]
    fn has_non_empty_data_line_is_false_for_comments_and_empty_blocks() {
        assert!(!has_non_empty_data_line(": heartbeat"));
        assert!(!has_non_empty_data_line(""));
        assert!(!has_non_empty_data_line("data: \ndata:   "));
    }

    #[test]
    fn has_non_empty_data_line_is_true_when_data_carries_content() {
        assert!(has_non_empty_data_line("event: x\ndata: {not json"));
        assert!(has_non_empty_data_line("data:{\"type\":\"ping\"}"));
    }

    // -- forward_or_drop ---------------------------------------------------
    //
    // Pins the exact backpressure decision `forward_or_drop` makes: drop
    // without blocking when the channel is full and nobody is attached
    // (safe -- a future resume replays from the durable log), but block
    // until room frees up when the channel is full and someone IS attached
    // (unsafe to drop -- no resume is coming to recover it while nominally
    // still connected).

    fn ping(nonce: &str) -> Frame {
        Frame::Ping(moshllm_proto::PingPong { nonce: nonce.into() })
    }

    #[tokio::test]
    async fn drops_without_blocking_when_full_and_nobody_attached() {
        let (tx, mut rx) = mpsc::channel::<Frame>(1);
        tx.try_send(ping("already-queued")).unwrap();
        let attached = Arc::new(AtomicBool::new(false));
        let id = RequestId::from_string("req_1".into());

        // Must return promptly even though the channel stays full for its
        // whole duration -- a real block here would stall the caller's
        // Anthropic read loop for the rest of an outage.
        tokio::time::timeout(
            std::time::Duration::from_millis(200),
            forward_or_drop(&tx, &attached, &id, ping("dropped")),
        )
        .await
        .expect("forward_or_drop must not block when nobody is attached");

        let got = rx.try_recv().expect("the original queued frame must still be there");
        assert!(matches!(got, Frame::Ping(p) if p.nonce == "already-queued"));
        assert!(
            rx.try_recv().is_err(),
            "the second frame must have been dropped, not queued behind the first"
        );
    }

    #[tokio::test]
    async fn blocks_until_room_when_full_and_attached() {
        let (tx, mut rx) = mpsc::channel::<Frame>(1);
        tx.try_send(ping("already-queued")).unwrap();
        let attached = Arc::new(AtomicBool::new(true));
        let id = RequestId::from_string("req_1".into());

        let send_fut = forward_or_drop(&tx, &attached, &id, ping("waits-for-room"));
        tokio::pin!(send_fut);

        // Must NOT complete while the channel is still full and a
        // connection is attached -- dropping here would lose the frame with
        // no future resume to recover it.
        tokio::select! {
            _ = &mut send_fut => panic!("forward_or_drop must block while attached and full"),
            _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => {}
        }

        // Draining the original frame frees capacity; the pending send can
        // now land instead of being dropped.
        let first = rx.recv().await.unwrap();
        assert!(matches!(first, Frame::Ping(p) if p.nonce == "already-queued"));
        tokio::time::timeout(std::time::Duration::from_millis(500), send_fut)
            .await
            .expect("forward_or_drop must complete once room frees up");
        let second = rx.recv().await.unwrap();
        assert!(matches!(second, Frame::Ping(p) if p.nonce == "waits-for-room"));
    }
}

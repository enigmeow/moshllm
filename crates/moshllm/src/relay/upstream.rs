use crate::relay::eventlog::EventLog;
use futures_util::StreamExt;
use moshllm_proto::{
    Credential, Frame, Headers, RequestComplete, RequestError, RequestId, ServerEvent,
    TerminalStatus,
};
use std::sync::Arc;
use tokio::sync::mpsc;

pub fn anthropic_base() -> String {
    std::env::var("MOSHLLM_ANTHROPIC_BASE")
        .unwrap_or_else(|_| "https://api.anthropic.com".to_string())
}

/// Parse one SSE block (the text between blank-line separators) into an event
/// name and its JSON payload. Returns None for comments and unparseable blocks —
/// the caller logs and skips rather than tearing down the stream.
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

/// Open the real Anthropic request and pump its SSE events into the log and out
/// to the gateway. Terminal outcome is always signalled exactly once.
pub async fn run(
    id: RequestId,
    path: String,
    body: String,
    headers: Headers,
    credential: Option<Credential>,
    log: Arc<EventLog>,
    out: mpsc::Sender<Frame>,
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
        let Ok(bytes) = chunk else { break };
        buf.push_str(&String::from_utf8_lossy(&bytes));

        while let Some(idx) = buf.find("\n\n") {
            let block: String = buf.drain(..idx + 2).collect();
            let Some((name, data)) = parse_sse_block(block.trim_end()) else { continue };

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
                    if out
                        .send(Frame::ServerEvent(ServerEvent {
                            request_id: id.clone(),
                            server_seq: seq,
                            event_name: name,
                            event_data: data,
                        }))
                        .await
                        .is_err()
                    {
                        // Gateway is gone. Keep reading Anthropic — that is the
                        // entire point — but stop forwarding.
                        tracing::debug!(%id, "gateway detached; continuing to record");
                    }
                }
                Err(e) => tracing::error!(%id, error = %e, "failed to append event"),
            }
        }
    }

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
}

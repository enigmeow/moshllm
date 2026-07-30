/// Keepalive emitted to Claude Code while the local/cloud link is down. A valid
/// Anthropic `ping`, never a fabricated text delta.
pub const PING: &str = "event: ping\ndata: {\"type\":\"ping\"}\n\n";

pub fn encode_event(name: &str, data: &serde_json::Value) -> String {
    format!("event: {name}\ndata: {}\n\n", serde_json::to_string(data).unwrap_or_default())
}

/// Translate a failure into the closest Anthropic-compatible stream error.
/// Required whenever response headers have already been sent.
pub fn anthropic_error_event(message: &str, kind: &str) -> String {
    encode_event(
        "error",
        &serde_json::json!({
            "type": "error",
            "error": { "type": kind, "message": message }
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ping_is_a_valid_anthropic_ping_block() {
        assert!(PING.starts_with("event: ping\n"));
        assert!(PING.ends_with("\n\n"), "SSE blocks end with a blank line");
        assert!(PING.contains("\"type\":\"ping\""));
    }

    #[test]
    fn encodes_an_event_with_a_trailing_blank_line() {
        let out = encode_event("content_block_delta", &serde_json::json!({"index": 0}));
        assert_eq!(out, "event: content_block_delta\ndata: {\"index\":0}\n\n");
    }

    #[test]
    fn error_event_is_shaped_like_anthropic() {
        let out = anthropic_error_event("Overloaded", "overloaded_error");
        assert!(out.starts_with("event: error\n"));
        let json: serde_json::Value =
            serde_json::from_str(out.lines().nth(1).unwrap().trim_start_matches("data: ")).unwrap();
        assert_eq!(json["type"], "error");
        assert_eq!(json["error"]["type"], "overloaded_error");
        assert_eq!(json["error"]["message"], "Overloaded");
    }

    #[test]
    fn never_emits_a_fabricated_text_delta() {
        assert!(!PING.contains("text_delta"));
        assert!(!anthropic_error_event("x", "y").contains("text_delta"));
    }
}

use crate::{Credential, RequestId};
use serde::{Deserialize, Serialize};

/// Header name/value pairs already reduced to the forward-allowlist by the
/// gateway. Ordered, because Anthropic permits repeated `anthropic-beta`.
pub type Headers = Vec<(String, String)>;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Frame {
    Hello(Hello),
    AuthChallenge(AuthChallenge),
    AuthResponse(AuthResponse),
    HelloAck(HelloAck),
    StartRequest(StartRequest),
    RequestAck(RequestAck),
    ServerEvent(ServerEvent),
    ResumeRequest(ResumeRequest),
    RequestComplete(RequestComplete),
    RequestError(RequestError),
    CancelRequest(CancelRequest),
    Ping(PingPong),
    Pong(PingPong),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Hello {
    pub protocol_version: u32,
    pub client_id: String,
    pub auth_kind: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AuthChallenge {
    pub client_id: String,
    pub nonce: String,
    pub server_time: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AuthResponse {
    pub client_id: String,
    pub timestamp: String,
    pub signature_alg: String,
    pub signature: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HelloAck {
    pub protocol_version: u32,
    pub relay_id: String,
    pub server_time: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StartRequest {
    pub request_id: RequestId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub claude_code_session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_agent_id: Option<String>,
    pub client_seq: u64,
    pub method: String,
    pub path: String,
    pub headers: Headers,
    pub body_hash: String,
    pub body: serde_json::Value,
    /// Forwarded per request. Never journaled, never logged, never hashed.
    pub upstream_credential: Credential,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RequestAck {
    pub request_id: RequestId,
    pub accepted: bool,
    pub next_server_seq: u64,
    /// Set when `accepted` is false because the same `request_id` arrived with a
    /// different `body_hash`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub conflict: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ServerEvent {
    pub request_id: RequestId,
    pub server_seq: u64,
    pub event_name: String,
    pub event_data: serde_json::Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ResumeRequest {
    pub request_id: RequestId,
    pub last_seen_server_seq: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TerminalStatus {
    Completed,
    Canceled,
    Failed,
}

impl TerminalStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            TerminalStatus::Completed => "completed",
            TerminalStatus::Canceled => "canceled",
            TerminalStatus::Failed => "failed",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RequestComplete {
    pub request_id: RequestId,
    pub final_server_seq: u64,
    pub status: TerminalStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upstream_message_id: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RequestError {
    pub request_id: RequestId,
    pub server_seq: u64,
    pub source: String,
    pub retryable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status_code: Option<u16>,
    pub message: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CancelRequest {
    pub request_id: RequestId,
    pub client_seq: u64,
    pub reason: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PingPong {
    pub nonce: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn start_request_tag_is_snake_case() {
        let f = Frame::StartRequest(StartRequest {
            request_id: RequestId::from_string("req_1".into()),
            claude_code_session_id: Some("sess_a".into()),
            agent_id: None,
            parent_agent_id: None,
            client_seq: 1,
            method: "POST".into(),
            path: "/v1/messages".into(),
            headers: vec![("anthropic-version".into(), "2023-06-01".into())],
            body_hash: "sha256:abc".into(),
            body: serde_json::json!({"model": "claude-opus-5"}),
            upstream_credential: Credential::new("Bearer".into(), "tok".into()),
        });
        let json = serde_json::to_value(&f).unwrap();
        assert_eq!(json["type"], "start_request");
        assert_eq!(json["request_id"], "req_1");
    }

    #[test]
    fn every_frame_round_trips() {
        let frames = vec![
            Frame::Hello(Hello {
                protocol_version: 1,
                client_id: "client_a".into(),
                auth_kind: "ed25519-challenge".into(),
            }),
            Frame::AuthChallenge(AuthChallenge {
                client_id: "client_a".into(),
                nonce: "bm9uY2U".into(),
                server_time: "2026-07-29T00:00:00Z".into(),
            }),
            Frame::AuthResponse(AuthResponse {
                client_id: "client_a".into(),
                timestamp: "2026-07-29T00:00:01Z".into(),
                signature_alg: "ed25519".into(),
                signature: "c2ln".into(),
            }),
            Frame::HelloAck(HelloAck {
                protocol_version: 1,
                relay_id: "relay_1".into(),
                server_time: "2026-07-29T00:00:02Z".into(),
            }),
            Frame::RequestAck(RequestAck {
                request_id: RequestId::from_string("req_1".into()),
                accepted: true,
                next_server_seq: 1,
                conflict: None,
            }),
            Frame::ServerEvent(ServerEvent {
                request_id: RequestId::from_string("req_1".into()),
                server_seq: 419,
                event_name: "content_block_delta".into(),
                event_data: serde_json::json!({"type": "content_block_delta"}),
            }),
            Frame::ResumeRequest(ResumeRequest {
                request_id: RequestId::from_string("req_1".into()),
                last_seen_server_seq: 418,
            }),
            Frame::RequestComplete(RequestComplete {
                request_id: RequestId::from_string("req_1".into()),
                final_server_seq: 502,
                status: TerminalStatus::Completed,
                upstream_message_id: Some("msg_x".into()),
            }),
            Frame::RequestError(RequestError {
                request_id: RequestId::from_string("req_1".into()),
                server_seq: 503,
                source: "anthropic".into(),
                retryable: false,
                status_code: Some(529),
                message: "Overloaded".into(),
            }),
            Frame::CancelRequest(CancelRequest {
                request_id: RequestId::from_string("req_1".into()),
                client_seq: 2,
                reason: "client_disconnected".into(),
            }),
            Frame::Ping(PingPong { nonce: "n".into() }),
            Frame::Pong(PingPong { nonce: "n".into() }),
        ];
        for f in frames {
            let json = serde_json::to_string(&f).unwrap();
            let back: Frame = serde_json::from_str(&json).unwrap();
            assert_eq!(
                serde_json::to_string(&back).unwrap(),
                json,
                "frame did not round-trip: {json}"
            );
        }
    }

    #[test]
    fn credential_is_not_in_debug_of_start_request() {
        let f = StartRequest {
            request_id: RequestId::from_string("req_1".into()),
            claude_code_session_id: None,
            agent_id: None,
            parent_agent_id: None,
            client_seq: 1,
            method: "POST".into(),
            path: "/v1/messages".into(),
            headers: vec![],
            body_hash: "sha256:abc".into(),
            body: serde_json::Value::Null,
            upstream_credential: Credential::new("Bearer".into(), "SUPERSECRET".into()),
        };
        assert!(!format!("{f:?}").contains("SUPERSECRET"));
    }

    #[test]
    fn unknown_frame_type_is_an_error_not_a_panic() {
        let r: Result<Frame, _> = serde_json::from_str(r#"{"type":"from_the_future"}"#);
        assert!(r.is_err());
    }
}

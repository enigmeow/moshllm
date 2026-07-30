use axum::http::HeaderMap;
use moshllm_proto::{Credential, Headers};

/// Headers forwarded verbatim to Anthropic. Everything absent from this list is
/// dropped: hop-by-hop headers, the gateway's own local auth, and anything a
/// future Claude Code version adds that we have not vetted.
const FORWARD: &[&str] = &[
    "anthropic-version",
    "anthropic-beta",
    "content-type",
    "x-claude-code-session-id",
    "x-claude-code-agent-id",
    "x-claude-code-parent-agent-id",
];

/// Split an inbound header map into forwardable headers and the upstream
/// credential. The credential is returned separately so it can never be
/// journaled alongside the rest.
pub fn filter_forwardable(map: &HeaderMap) -> (Headers, Option<Credential>) {
    let mut out: Headers = Vec::new();
    let mut credential = None;

    for (name, value) in map.iter() {
        let lname = name.as_str().to_ascii_lowercase();
        let Ok(v) = value.to_str() else { continue };

        if lname == "authorization" {
            // "Bearer <token>" — keep the scheme, which is safe to log.
            let (scheme, token) = v.split_once(' ').unwrap_or(("Bearer", v));
            credential = Some(Credential::new(scheme.to_string(), token.to_string()));
            continue;
        }
        if lname == "x-api-key" {
            credential = Some(Credential::new("x-api-key".into(), v.to_string()));
            continue;
        }
        if FORWARD.contains(&lname.as_str()) {
            out.push((lname, v.to_string()));
        }
    }

    (out, credential)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    fn map(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut m = HeaderMap::new();
        for (k, v) in pairs {
            m.append(
                axum::http::HeaderName::from_bytes(k.as_bytes()).unwrap(),
                HeaderValue::from_str(v).unwrap(),
            );
        }
        m
    }

    #[test]
    fn extracts_bearer_credential_and_keeps_it_out_of_headers() {
        let (headers, cred) = filter_forwardable(&map(&[
            ("authorization", "Bearer sk-ant-oat01-secret"),
            ("anthropic-version", "2023-06-01"),
        ]));
        let cred = cred.expect("credential extracted");
        assert_eq!(cred.scheme(), "Bearer");
        assert_eq!(cred.expose(), "sk-ant-oat01-secret");
        assert!(
            !headers.iter().any(|(k, _)| k == "authorization"),
            "credential must not appear in the forwardable header list"
        );
        assert_eq!(headers, vec![("anthropic-version".to_string(), "2023-06-01".to_string())]);
    }

    #[test]
    fn extracts_api_key_credential() {
        let (headers, cred) = filter_forwardable(&map(&[("x-api-key", "sk-ant-api03-secret")]));
        let cred = cred.expect("credential extracted");
        assert_eq!(cred.scheme(), "x-api-key");
        assert_eq!(cred.expose(), "sk-ant-api03-secret");
        assert!(headers.is_empty());
    }

    #[test]
    fn drops_everything_not_on_the_allowlist() {
        let (headers, _) = filter_forwardable(&map(&[
            ("connection", "keep-alive"),
            ("transfer-encoding", "chunked"),
            ("cookie", "session=abc"),
            ("x-moshllm-debug", "1"),
            ("user-agent", "claude-code/1.0"),
        ]));
        assert!(headers.is_empty(), "unexpected forwarded headers: {headers:?}");
    }

    #[test]
    fn preserves_repeated_anthropic_beta_values_intact() {
        let (headers, _) = filter_forwardable(&map(&[
            ("anthropic-beta", "oauth-2025-04-20"),
            ("anthropic-beta", "fine-grained-tool-streaming-2025-05-14"),
        ]));
        let betas: Vec<&String> = headers
            .iter()
            .filter(|(k, _)| k == "anthropic-beta")
            .map(|(_, v)| v)
            .collect();
        assert_eq!(betas.len(), 2, "both beta values must survive: {headers:?}");
        assert!(betas.iter().any(|v| v.as_str() == "oauth-2025-04-20"));
    }

    #[test]
    fn claude_code_session_headers_are_forwarded() {
        let (headers, _) = filter_forwardable(&map(&[
            ("X-Claude-Code-Session-Id", "sess_a"),
            ("X-Claude-Code-Agent-Id", "agent_b"),
        ]));
        assert!(headers.contains(&("x-claude-code-session-id".into(), "sess_a".into())));
        assert!(headers.contains(&("x-claude-code-agent-id".into(), "agent_b".into())));
    }

    #[test]
    fn no_credential_present_is_not_an_error() {
        let (_, cred) = filter_forwardable(&map(&[("anthropic-version", "2023-06-01")]));
        assert!(cred.is_none());
    }
}

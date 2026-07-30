use sha2::{Digest, Sha256};

/// Hash of the request body bytes ONLY. Never headers, never credentials —
/// otherwise a token refresh between a retry would look like an idempotency
/// conflict on a byte-identical request.
pub fn body_hash(bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(bytes);
    format!("sha256:{:x}", h.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stable_and_prefixed() {
        let a = body_hash(b"{\"model\":\"claude-opus-5\"}");
        let b = body_hash(b"{\"model\":\"claude-opus-5\"}");
        assert_eq!(a, b);
        assert!(a.starts_with("sha256:"));
        assert_eq!(a.len(), "sha256:".len() + 64);
    }

    #[test]
    fn differs_on_different_bodies() {
        assert_ne!(body_hash(b"a"), body_hash(b"b"));
    }

    #[test]
    fn empty_body_is_hashable() {
        assert!(body_hash(b"").starts_with("sha256:"));
    }
}

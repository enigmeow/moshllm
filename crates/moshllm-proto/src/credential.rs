use serde::{Deserialize, Serialize};
use std::fmt;

/// An upstream Anthropic credential forwarded on behalf of Claude Code.
///
/// Invariants enforced by this type and its callers:
/// - `Debug` never reveals the token.
/// - It is never passed to `journal.rs` or `eventlog.rs`.
/// - It never contributes to `body_hash`.
#[derive(Clone, Serialize, Deserialize)]
pub struct Credential {
    scheme: String,
    token: String,
}

impl Credential {
    pub fn new(scheme: String, token: String) -> Self {
        Self { scheme, token }
    }
    pub fn scheme(&self) -> &str {
        &self.scheme
    }
    /// Deliberately verbose name: every call site is an audit point.
    pub fn expose(&self) -> &str {
        &self.token
    }
}

impl fmt::Debug for Credential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Credential({}, <redacted>)", self.scheme)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &str = "sk-ant-oat01-do-not-leak-me";

    #[test]
    fn debug_never_reveals_token() {
        let c = Credential::new("Bearer".into(), SECRET.into());
        let rendered = format!("{c:?}");
        assert!(!rendered.contains(SECRET), "Debug leaked the token: {rendered}");
        assert!(rendered.contains("<redacted>"));
        assert!(rendered.contains("Bearer"), "scheme is safe and useful to log");
    }

    #[test]
    fn expose_returns_the_token() {
        let c = Credential::new("Bearer".into(), SECRET.into());
        assert_eq!(c.expose(), SECRET);
    }
}

//! Acceptance test per Task 18: the credential-never-at-rest audit. See
//! `.superpowers/sdd/.../task-18-brief.md`.
//!
//! This is the test that matters most in the whole plan (design §3.3): the
//! upstream Anthropic credential is memory-only and must never reach either
//! SQLite store. It is checked against the raw bytes SQLite actually wrote
//! to disk -- not rows selected back through `dump_all_text`'s `SELECT` --
//! so a future schema change that starts persisting a header cannot pass
//! this test by hiding behind an accessor that simply never selects the new
//! column.

mod harness;

use harness::Harness;
use std::path::{Path, PathBuf};
use std::time::Duration;

const SECRET: &str = "sk-ant-oat01-SENTINEL-MUST-NEVER-PERSIST";

fn sidecar_path(path: &Path, suffix: &str) -> PathBuf {
    let mut s = path.as_os_str().to_os_string();
    s.push(suffix);
    PathBuf::from(s)
}

/// Read a SQLite database's raw bytes off disk, including its `-wal` and
/// `-shm` sidecars.
///
/// Both `Journal::open` and `EventLog::open` turn on WAL mode, so a value
/// written just before this read may still live only in the `-wal` file and
/// not yet be checkpointed into the main database file (SQLite's default WAL
/// auto-checkpoint threshold is ~1000 pages; a handful of test rows never
/// gets close). Reading the main file alone would make this audit silently
/// blind to exactly that window -- a false negative on the project's single
/// most important invariant. `-shm` (the WAL index) is read too for
/// completeness, though it is not expected to hold row data.
fn raw_db_bytes(path: &Path) -> Vec<u8> {
    let mut bytes = std::fs::read(path).unwrap_or_default();
    for suffix in ["-wal", "-shm"] {
        if let Ok(extra) = std::fs::read(sidecar_path(path, suffix)) {
            bytes.extend_from_slice(&extra);
        }
    }
    bytes
}

/// Regression this catches: `headers::filter_forwardable` no longer
/// stripping `authorization`/`x-api-key` before the header list reaches
/// `JournaledRequest`/`EventLog::create_request`, or a future change to
/// either schema that starts persisting a credential-bearing field anywhere
/// -- inside the `SELECT`ed columns (caught by the `dump_all_text` checks)
/// or outside them (caught only by the raw-file checks, which is the whole
/// reason those exist).
#[tokio::test]
async fn the_credential_never_reaches_either_store_including_the_wal_sidecar() {
    let h = Harness::start().await;
    let client = reqwest::Client::new();

    let resp = client
        .post(format!("{}/v1/messages", h.gateway_url))
        .header("authorization", format!("Bearer {SECRET}"))
        .header("anthropic-version", "2023-06-01")
        .header("anthropic-beta", "oauth-2025-04-20")
        .body(r#"{"model":"claude-opus-5","stream":true}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    tokio::time::sleep(Duration::from_millis(300)).await;
    h.anthropic.emit("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n");
    h.anthropic.finish();
    tokio::time::sleep(Duration::from_millis(300)).await;
    drop(resp);

    let journal = h.gateway_journal.dump_all_text().await.unwrap();
    assert!(!journal.contains(SECRET), "credential found in the gateway journal (via SELECT)");
    let eventlog = h.relay_log.dump_all_text().await.unwrap();
    assert!(!eventlog.contains(SECRET), "credential found in the relay event log (via SELECT)");

    for path in [&h.cfg.journal_path, &h.cfg.eventlog_path] {
        // Sanity-check the assumption `raw_db_bytes` depends on: that WAL
        // mode is genuinely active and genuinely holds unread data right
        // now. If this ever stops being true (e.g. a future change adds an
        // explicit checkpoint-on-write), the `-wal` read below becomes dead
        // code and silently stops testing anything -- better to fail loudly
        // here than pass vacuously there.
        let wal_len =
            std::fs::metadata(sidecar_path(path, "-wal")).map(|m| m.len()).unwrap_or(0);
        assert!(
            wal_len > 0,
            "expected a non-empty -wal sidecar for {} (WAL mode should be on and \
             nothing should have checkpointed yet)",
            path.display()
        );

        let bytes = raw_db_bytes(path);
        let text = String::from_utf8_lossy(&bytes);

        // Positive control: prove this audit actually inspected live data,
        // not an empty or wrong file. Without this, the SECRET-absence
        // assertion below could pass by reading nothing at all.
        assert!(
            text.contains("claude-opus-5"),
            "raw read of {} (+ -wal/-shm) found none of the request's own, non-secret body \
             content -- this audit is not seeing live data, so the absence check below \
             proves nothing",
            path.display()
        );

        assert!(
            !text.contains(SECRET),
            "credential found in raw db file {} (including -wal/-shm sidecars)",
            path.display()
        );
    }
}

/// Fills a gap between two existing `headers.rs` unit tests, neither of
/// which sends `authorization` and `anthropic-beta` together in the same
/// request: `extracts_bearer_credential_and_keeps_it_out_of_headers` sends
/// `authorization` with `anthropic-version` (no beta header), and
/// `preserves_repeated_anthropic_beta_values_intact` sends only
/// `anthropic-beta` (no authorization header). A regression that only
/// manifests when both are present together -- e.g. an early `continue` in
/// the credential branch that skips whatever header-processing came after
/// it in a future refactor -- would not be caught by either.
///
/// Regression this catches: dropping `anthropic-beta: oauth-2025-04-20`
/// turns a valid Claude subscription (OAuth) token into a plain, unrecognized
/// bearer token from Anthropic's point of view -- a silent 401 for exactly
/// the users this header exists for.
#[tokio::test]
async fn the_oauth_beta_header_survives_the_allowlist_alongside_a_credential() {
    use axum::http::{HeaderMap, HeaderName, HeaderValue};
    use moshllm::headers::filter_forwardable;

    let mut m = HeaderMap::new();
    m.append(
        HeaderName::from_static("anthropic-beta"),
        HeaderValue::from_static("oauth-2025-04-20"),
    );
    m.append(HeaderName::from_static("authorization"), HeaderValue::from_static("Bearer tok"));

    let (fwd, cred) = filter_forwardable(&m);
    assert!(
        fwd.iter().any(|(k, v)| k == "anthropic-beta" && v == "oauth-2025-04-20"),
        "dropping this header turns a valid subscription token into a 401: {fwd:?}"
    );
    assert!(
        !fwd.iter().any(|(k, _)| k == "authorization"),
        "the credential must not also appear in the forwarded header list: {fwd:?}"
    );
    let cred = cred.expect("credential extracted");
    assert_eq!(cred.expose(), "tok");
}

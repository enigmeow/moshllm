use anyhow::Context;
use moshllm_proto::{Headers, RequestId, ServerEvent, TerminalStatus};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::{Row, SqlitePool};
use std::path::Path;
use std::str::FromStr;
use std::time::Duration;

/// Result of an idempotent `start_request`.
#[derive(Clone, Debug, PartialEq)]
pub enum CreateOutcome {
    /// New request; the caller should now open the upstream Anthropic request.
    Created,
    /// Same `request_id` and same `body_hash` — a retry. Do NOT open a second
    /// upstream request; resume from `next_server_seq`.
    AlreadyExists { next_server_seq: u64 },
    /// Same `request_id`, different `body_hash`. Reject.
    Conflict { existing_body_hash: String },
}

pub struct EventLog {
    pool: SqlitePool,
}

/// A request's recorded terminal outcome. See `EventLog::terminal_status`.
#[derive(Clone, Debug, PartialEq)]
pub struct Terminal {
    pub status: TerminalStatus,
    pub final_server_seq: u64,
    pub upstream_message_id: Option<String>,
}

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS requests (
    request_id          TEXT PRIMARY KEY,
    client_id           TEXT NOT NULL,
    body_hash           TEXT NOT NULL,
    headers             TEXT NOT NULL,
    body                TEXT NOT NULL,
    terminal_status     TEXT,
    final_server_seq    INTEGER,
    upstream_message_id TEXT,
    created_at          TEXT NOT NULL DEFAULT (datetime('now')),
    terminal_at         TEXT
);
CREATE TABLE IF NOT EXISTS events (
    request_id  TEXT NOT NULL,
    server_seq  INTEGER NOT NULL,
    event_name  TEXT NOT NULL,
    event_data  TEXT NOT NULL,
    received_at TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (request_id, server_seq)
);
CREATE INDEX IF NOT EXISTS events_by_request ON events (request_id, server_seq);
"#;

impl EventLog {
    pub async fn open(path: &Path) -> anyhow::Result<Self> {
        let opts = SqliteConnectOptions::from_str(&format!("sqlite://{}", path.display()))
            .context("building sqlite options")?
            .create_if_missing(true)
            // WAL lets readers proceed while a writer holds the lock, and
            // busy_timeout makes genuine write contention across the pool's
            // multiple connections queue instead of failing immediately with
            // "database is locked". Neither one, alone or together, fixes
            // the read-then-write upgrade deadlock in `append_event` — that
            // requires the single-statement INSERT below.
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
            .busy_timeout(Duration::from_secs(5));
        let pool = SqlitePoolOptions::new().max_connections(8).connect_with(opts).await?;
        sqlx::raw_sql(SCHEMA).execute(&pool).await?;
        Ok(Self { pool })
    }

    pub async fn open_memory() -> anyhow::Result<Self> {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await?;
        sqlx::raw_sql(SCHEMA).execute(&pool).await?;
        Ok(Self { pool })
    }

    /// Persist request metadata BEFORE the caller opens Anthropic. This ordering
    /// is what prevents a duplicate upstream request after a gateway retry.
    ///
    /// Takes no credential parameter — the credential is attached to the
    /// outbound HTTP request and never stored.
    pub async fn create_request(
        &self,
        id: &RequestId,
        body_hash: &str,
        headers: &Headers,
        body: &str,
        client_id: &str,
    ) -> anyhow::Result<CreateOutcome> {
        let existing: Option<String> =
            sqlx::query("SELECT body_hash FROM requests WHERE request_id = ?1")
                .bind(id.as_str())
                .fetch_optional(&self.pool)
                .await?
                .map(|r| r.get("body_hash"));

        if let Some(existing_hash) = existing {
            if existing_hash != body_hash {
                return Ok(CreateOutcome::Conflict { existing_body_hash: existing_hash });
            }
            let max: Option<i64> =
                sqlx::query("SELECT MAX(server_seq) AS m FROM events WHERE request_id = ?1")
                    .bind(id.as_str())
                    .fetch_one(&self.pool)
                    .await?
                    .get("m");
            return Ok(CreateOutcome::AlreadyExists {
                next_server_seq: max.unwrap_or(0) as u64 + 1,
            });
        }

        sqlx::query(
            "INSERT INTO requests (request_id, client_id, body_hash, headers, body)
             VALUES (?1,?2,?3,?4,?5)",
        )
        .bind(id.as_str())
        .bind(client_id)
        .bind(body_hash)
        .bind(serde_json::to_string(headers)?)
        .bind(body)
        .execute(&self.pool)
        .await?;
        Ok(CreateOutcome::Created)
    }

    /// Append one upstream SSE event, assigning the next `server_seq` for this
    /// request. Monotonic per `request_id`; no cross-request ordering.
    ///
    /// This used to be `pool.begin()` + `SELECT MAX(server_seq)` +
    /// `INSERT` inside a deferred transaction. That shape is a classic
    /// SQLite upgrade deadlock under concurrency: the SELECT takes a shared
    /// read lock, and two concurrent callers both holding that read lock
    /// then both try to upgrade to a write lock for the INSERT — neither can
    /// proceed, and `busy_timeout` cannot help because it's not ordinary
    /// contention for a lock that will be released, it's a mutual wait.
    ///
    /// The fix is to do it in one statement: the INSERT computes its own
    /// `server_seq` via a correlated subquery in the VALUES list. SQLite
    /// evaluates that subquery as part of taking the write lock for the
    /// INSERT itself, so there is no separate read step and thus nothing to
    /// deadlock on — concurrent callers simply queue for the write lock
    /// (which `busy_timeout` now covers) and each one's subquery sees the
    /// previous one's committed row.
    pub async fn append_event(
        &self,
        id: &RequestId,
        event_name: &str,
        event_data: &serde_json::Value,
    ) -> anyhow::Result<u64> {
        // `RETURNING` reports the `server_seq` actually written by *this*
        // INSERT (SQLite evaluates it against the just-inserted row, not a
        // fresh SELECT), so it can't observe a different concurrent
        // request's row the way a follow-up read could.
        let seq: i64 = sqlx::query_scalar(
            "INSERT INTO events (request_id, server_seq, event_name, event_data)
             VALUES (
                 ?1,
                 (SELECT COALESCE(MAX(server_seq), 0) + 1 FROM events WHERE request_id = ?1),
                 ?2,
                 ?3
             )
             RETURNING server_seq",
        )
        .bind(id.as_str())
        .bind(event_name)
        .bind(serde_json::to_string(event_data)?)
        .fetch_one(&self.pool)
        .await?;
        Ok(seq as u64)
    }

    pub async fn events_after(
        &self,
        id: &RequestId,
        after_seq: u64,
    ) -> anyhow::Result<Vec<ServerEvent>> {
        let rows = sqlx::query(
            "SELECT server_seq, event_name, event_data FROM events
             WHERE request_id = ?1 AND server_seq > ?2
             ORDER BY server_seq ASC",
        )
        .bind(id.as_str())
        .bind(after_seq as i64)
        .fetch_all(&self.pool)
        .await?;

        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            out.push(ServerEvent {
                request_id: id.clone(),
                server_seq: r.get::<i64, _>("server_seq") as u64,
                event_name: r.get("event_name"),
                event_data: serde_json::from_str(r.get::<String, _>("event_data").as_str())?,
            });
        }
        Ok(out)
    }

    /// The terminal outcome previously recorded by `mark_terminal`, if any.
    ///
    /// Lets a `ResumeRequest` handler tell whether a request it's about to
    /// replay events for already finished -- and, if so, resend a
    /// completion signal itself instead of depending on the original
    /// `RequestComplete`/`RequestError` frame having survived whatever
    /// connection was live at the time (it may not have: see
    /// `registry::run_frame_loop`'s doc comment on the narrow window where a
    /// frame in flight during a connection handoff can be lost). This is
    /// what makes resume self-healing for terminal state instead of
    /// depending on a single frame delivery that has no replay of its own.
    pub async fn terminal_status(&self, id: &RequestId) -> anyhow::Result<Option<Terminal>> {
        let Some(row) = sqlx::query(
            "SELECT terminal_status, final_server_seq, upstream_message_id
             FROM requests WHERE request_id = ?1",
        )
        .bind(id.as_str())
        .fetch_optional(&self.pool)
        .await?
        else {
            return Ok(None);
        };

        let Some(status): Option<String> = row.get("terminal_status") else {
            return Ok(None); // request exists but hasn't reached a terminal state yet
        };
        let status = match status.as_str() {
            "completed" => TerminalStatus::Completed,
            "canceled" => TerminalStatus::Canceled,
            "failed" => TerminalStatus::Failed,
            other => anyhow::bail!("unrecognized terminal_status {other:?} for {id}"),
        };
        let final_server_seq: Option<i64> = row.get("final_server_seq");
        let upstream_message_id: Option<String> = row.get("upstream_message_id");
        Ok(Some(Terminal {
            status,
            final_server_seq: final_server_seq.unwrap_or(0) as u64,
            upstream_message_id,
        }))
    }

    pub async fn mark_terminal(
        &self,
        id: &RequestId,
        status: TerminalStatus,
        final_seq: u64,
        upstream_message_id: Option<&str>,
    ) -> anyhow::Result<()> {
        sqlx::query(
            "UPDATE requests
             SET terminal_status = ?2, final_server_seq = ?3, upstream_message_id = ?4,
                 terminal_at = datetime('now')
             WHERE request_id = ?1",
        )
        .bind(id.as_str())
        .bind(status.as_str())
        .bind(final_seq as i64)
        .bind(upstream_message_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Delete terminal requests and their events once they have aged past
    /// `retention`. Active requests are never purged regardless of age.
    pub async fn purge_expired(&self, retention: Duration) -> anyhow::Result<u64> {
        let secs = retention.as_secs() as i64;
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "DELETE FROM events WHERE request_id IN (
                 SELECT request_id FROM requests
                 WHERE terminal_at IS NOT NULL
                   AND terminal_at <= datetime('now', printf('-%d seconds', ?1))
             )",
        )
        .bind(secs)
        .execute(&mut *tx)
        .await?;
        let res = sqlx::query(
            "DELETE FROM requests
             WHERE terminal_at IS NOT NULL
               AND terminal_at <= datetime('now', printf('-%d seconds', ?1))",
        )
        .bind(secs)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(res.rows_affected())
    }

    pub async fn dump_all_text(&self) -> anyhow::Result<String> {
        let mut s = String::new();
        for r in sqlx::query("SELECT headers, body, body_hash FROM requests")
            .fetch_all(&self.pool)
            .await?
        {
            s.push_str(&r.get::<String, _>("headers"));
            s.push_str(&r.get::<String, _>("body"));
            s.push_str(&r.get::<String, _>("body_hash"));
        }
        for r in sqlx::query("SELECT event_name, event_data FROM events")
            .fetch_all(&self.pool)
            .await?
        {
            s.push_str(&r.get::<String, _>("event_name"));
            s.push_str(&r.get::<String, _>("event_data"));
        }
        Ok(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn headers() -> Headers {
        vec![("anthropic-version".into(), "2023-06-01".into())]
    }

    async fn log() -> EventLog {
        EventLog::open_memory().await.unwrap()
    }

    /// A unique, file-backed temp path. Concurrency bugs caused by SQLite's
    /// locking model (as opposed to bugs in our own logic) don't reproduce
    /// against `:memory:` — the memory pool here is `max_connections(1)`
    /// anyway, so only one connection ever exists and there is nothing to
    /// contend over. A real file with the production pool (`max_connections(8)`)
    /// is required to exercise genuine multi-connection contention.
    fn tempdir() -> std::path::PathBuf {
        let p = std::env::temp_dir().join(format!(
            "moshllm-eventlog-test-{}",
            crate::auth::verify::new_nonce().replace(['/', '+'], "_")
        ));
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    /// Reproduces the "database is locked" bug: N concurrent `append_event`
    /// calls against the SAME `request_id`, on a file-backed pool with more
    /// than one connection. Before the fix, `append_event` opened a deferred
    /// transaction, read `MAX(server_seq)`, then wrote — two concurrent
    /// transactions both hold the shared read lock taken by the SELECT and
    /// then both try to upgrade to a write lock, which SQLite cannot resolve
    /// (an upgrade deadlock, not ordinary busy contention that `busy_timeout`
    /// could queue through). Every call must succeed and the assigned
    /// sequences must be exactly `1..=N`, no gaps, no duplicates.
    #[tokio::test]
    async fn concurrent_appends_to_the_same_request_id_are_gap_free_and_duplicate_free() {
        let dir = tempdir();
        let log = Arc::new(EventLog::open(&dir.join("events.db")).await.unwrap());
        let id = RequestId::from_string("req_concurrent".into());
        log.create_request(&id, "sha256:a", &headers(), "{}", "c").await.unwrap();

        const N: usize = 12;
        let mut handles = Vec::with_capacity(N);
        for i in 0..N {
            let log = Arc::clone(&log);
            let id = id.clone();
            handles.push(tokio::spawn(async move {
                log.append_event(&id, "content_block_delta", &serde_json::json!({"i": i}))
                    .await
            }));
        }

        let mut seqs = Vec::with_capacity(N);
        for h in handles {
            let seq = h
                .await
                .unwrap()
                .expect("append_event must not fail under concurrent contention");
            seqs.push(seq);
        }
        seqs.sort_unstable();
        assert_eq!(
            seqs,
            (1..=N as u64).collect::<Vec<_>>(),
            "sequences must be exactly 1..=N with no gaps or duplicates"
        );

        let replayed = log.events_after(&id, 0).await.unwrap();
        let replayed_seqs: Vec<u64> = replayed.iter().map(|e| e.server_seq).collect();
        assert_eq!(
            replayed_seqs,
            (1..=N as u64).collect::<Vec<_>>(),
            "events_after must replay all N events in ascending order"
        );
    }

    /// The 20-concurrent-stream acceptance test produces writes across many
    /// DIFFERENT `request_id`s at once, not just contention within one. This
    /// must also succeed cleanly (and does even before the fix, since
    /// separate request_ids don't share a `MAX(server_seq)` read — but it's
    /// worth pinning so a future change doesn't regress it).
    #[tokio::test]
    async fn concurrent_appends_across_different_request_ids_all_start_at_one() {
        let dir = tempdir();
        let log = Arc::new(EventLog::open(&dir.join("events.db")).await.unwrap());

        const N: usize = 12;
        let mut handles = Vec::with_capacity(N);
        for i in 0..N {
            let log = Arc::clone(&log);
            handles.push(tokio::spawn(async move {
                let id = RequestId::from_string(format!("req_{i}"));
                log.create_request(&id, "sha256:a", &headers(), "{}", "c")
                    .await
                    .unwrap();
                log.append_event(&id, "content_block_delta", &serde_json::json!({"i": i}))
                    .await
            }));
        }

        for h in handles {
            let seq = h
                .await
                .unwrap()
                .expect("append_event must not fail under concurrent contention");
            assert_eq!(seq, 1, "each distinct request_id starts its own sequence at 1");
        }
    }

    #[tokio::test]
    async fn first_create_is_created() {
        let l = log().await;
        let id = RequestId::from_string("req_1".into());
        let out = l
            .create_request(&id, "sha256:a", &headers(), "{}", "client_a")
            .await
            .unwrap();
        assert_eq!(out, CreateOutcome::Created);
    }

    #[tokio::test]
    async fn same_id_same_hash_is_a_retry_not_a_new_request() {
        let l = log().await;
        let id = RequestId::from_string("req_1".into());
        l.create_request(&id, "sha256:a", &headers(), "{}", "client_a")
            .await
            .unwrap();
        l.append_event(&id, "message_start", &serde_json::json!({"a":1}))
            .await
            .unwrap();
        let out = l
            .create_request(&id, "sha256:a", &headers(), "{}", "client_a")
            .await
            .unwrap();
        assert_eq!(out, CreateOutcome::AlreadyExists { next_server_seq: 2 });
    }

    #[tokio::test]
    async fn same_id_different_hash_is_a_conflict() {
        let l = log().await;
        let id = RequestId::from_string("req_1".into());
        l.create_request(&id, "sha256:a", &headers(), "{}", "client_a")
            .await
            .unwrap();
        let out = l
            .create_request(&id, "sha256:DIFFERENT", &headers(), "{}", "client_a")
            .await
            .unwrap();
        assert_eq!(
            out,
            CreateOutcome::Conflict { existing_body_hash: "sha256:a".into() }
        );
    }

    #[tokio::test]
    async fn server_seq_is_monotonic_from_one() {
        let l = log().await;
        let id = RequestId::from_string("req_1".into());
        l.create_request(&id, "sha256:a", &headers(), "{}", "c").await.unwrap();
        for expected in 1..=5u64 {
            let seq = l
                .append_event(&id, "content_block_delta", &serde_json::json!({"i": expected}))
                .await
                .unwrap();
            assert_eq!(seq, expected);
        }
    }

    #[tokio::test]
    async fn sequences_are_independent_per_request() {
        let l = log().await;
        let a = RequestId::from_string("req_a".into());
        let b = RequestId::from_string("req_b".into());
        l.create_request(&a, "sha256:a", &headers(), "{}", "c").await.unwrap();
        l.create_request(&b, "sha256:b", &headers(), "{}", "c").await.unwrap();
        assert_eq!(l.append_event(&a, "e", &serde_json::json!({})).await.unwrap(), 1);
        assert_eq!(l.append_event(&b, "e", &serde_json::json!({})).await.unwrap(), 1);
        assert_eq!(l.append_event(&a, "e", &serde_json::json!({})).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn replay_returns_only_events_after_the_cursor_in_order() {
        let l = log().await;
        let id = RequestId::from_string("req_1".into());
        l.create_request(&id, "sha256:a", &headers(), "{}", "c").await.unwrap();
        for i in 1..=5 {
            l.append_event(&id, "content_block_delta", &serde_json::json!({"i": i}))
                .await
                .unwrap();
        }
        let replayed = l.events_after(&id, 2).await.unwrap();
        let seqs: Vec<u64> = replayed.iter().map(|e| e.server_seq).collect();
        assert_eq!(seqs, vec![3, 4, 5], "no gaps, no duplicates, ascending");
        assert_eq!(replayed[0].event_data["i"], 3);
    }

    #[tokio::test]
    async fn replay_from_zero_returns_everything() {
        let l = log().await;
        let id = RequestId::from_string("req_1".into());
        l.create_request(&id, "sha256:a", &headers(), "{}", "c").await.unwrap();
        l.append_event(&id, "e", &serde_json::json!({})).await.unwrap();
        assert_eq!(l.events_after(&id, 0).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn replay_past_the_end_is_empty_not_an_error() {
        let l = log().await;
        let id = RequestId::from_string("req_1".into());
        l.create_request(&id, "sha256:a", &headers(), "{}", "c").await.unwrap();
        assert!(l.events_after(&id, 999).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn terminal_status_is_none_for_an_active_request() {
        let l = log().await;
        let id = RequestId::from_string("req_1".into());
        l.create_request(&id, "sha256:a", &headers(), "{}", "c").await.unwrap();
        l.append_event(&id, "e", &serde_json::json!({})).await.unwrap();
        assert_eq!(l.terminal_status(&id).await.unwrap(), None);
    }

    #[tokio::test]
    async fn terminal_status_is_none_for_an_unknown_request() {
        let l = log().await;
        let id = RequestId::from_string("req_never_created".into());
        assert_eq!(l.terminal_status(&id).await.unwrap(), None);
    }

    #[tokio::test]
    async fn terminal_status_reflects_mark_terminal() {
        let l = log().await;
        let id = RequestId::from_string("req_1".into());
        l.create_request(&id, "sha256:a", &headers(), "{}", "c").await.unwrap();
        let seq = l.append_event(&id, "e", &serde_json::json!({})).await.unwrap();
        l.mark_terminal(&id, TerminalStatus::Failed, seq, None).await.unwrap();
        let terminal = l.terminal_status(&id).await.unwrap().expect("must be terminal now");
        assert_eq!(terminal.status, TerminalStatus::Failed);
        assert_eq!(terminal.final_server_seq, seq);
        assert_eq!(terminal.upstream_message_id, None);
    }

    #[tokio::test]
    async fn purge_keeps_active_requests_regardless_of_age() {
        let l = log().await;
        let id = RequestId::from_string("req_1".into());
        l.create_request(&id, "sha256:a", &headers(), "{}", "c").await.unwrap();
        l.append_event(&id, "e", &serde_json::json!({})).await.unwrap();
        // Retention of zero would purge anything eligible; an active request is not.
        assert_eq!(l.purge_expired(Duration::ZERO).await.unwrap(), 0);
        assert_eq!(l.events_after(&id, 0).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn purge_removes_terminal_requests_and_their_events() {
        let l = log().await;
        let id = RequestId::from_string("req_1".into());
        l.create_request(&id, "sha256:a", &headers(), "{}", "c").await.unwrap();
        let seq = l.append_event(&id, "e", &serde_json::json!({})).await.unwrap();
        l.mark_terminal(&id, TerminalStatus::Completed, seq, Some("msg_x"))
            .await
            .unwrap();
        assert_eq!(l.purge_expired(Duration::ZERO).await.unwrap(), 1);
        assert!(l.events_after(&id, 0).await.unwrap().is_empty());
    }

    // The two tests above only ever call `purge_expired(Duration::ZERO)`, which
    // exercises `terminal_at IS NOT NULL` but never the `-%d seconds` retention
    // offset itself (a `Duration::ZERO` window can't distinguish `-%d` from
    // `+%d` or from the offset being dropped entirely). These two tests pin the
    // sign with a nonzero retention window.

    #[tokio::test]
    async fn purge_keeps_recent_terminal_requests_within_retention_window() {
        let l = log().await;
        let id = RequestId::from_string("req_1".into());
        l.create_request(&id, "sha256:a", &headers(), "{}", "c").await.unwrap();
        let seq = l.append_event(&id, "e", &serde_json::json!({})).await.unwrap();
        l.mark_terminal(&id, TerminalStatus::Completed, seq, Some("msg_x"))
            .await
            .unwrap();
        // terminal_at is "now"; a 1-hour retention window has not elapsed yet.
        assert_eq!(l.purge_expired(Duration::from_secs(3600)).await.unwrap(), 0);
        assert_eq!(l.events_after(&id, 0).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn purge_removes_terminal_requests_older_than_retention_window() {
        let l = log().await;
        let id = RequestId::from_string("req_1".into());
        l.create_request(&id, "sha256:a", &headers(), "{}", "c").await.unwrap();
        let seq = l.append_event(&id, "e", &serde_json::json!({})).await.unwrap();
        l.mark_terminal(&id, TerminalStatus::Completed, seq, Some("msg_x"))
            .await
            .unwrap();
        // Backdate terminal_at to 2 hours ago so it falls outside a 1-hour
        // retention window. This test-only UPDATE reaches the pool directly
        // (accessible here because `tests` is a submodule of `eventlog`, which
        // owns the private `pool` field); no production code needs this.
        sqlx::query(
            "UPDATE requests SET terminal_at = datetime('now', '-2 hours') WHERE request_id = ?1",
        )
        .bind(id.as_str())
        .execute(&l.pool)
        .await
        .unwrap();
        assert_eq!(l.purge_expired(Duration::from_secs(3600)).await.unwrap(), 1);
        assert!(l.events_after(&id, 0).await.unwrap().is_empty());
    }
}

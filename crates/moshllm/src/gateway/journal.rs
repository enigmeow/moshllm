use anyhow::Context;
use moshllm_proto::{Headers, RequestId};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::{Row, SqlitePool};
use std::path::Path;
use std::str::FromStr;

/// A request durably recorded by the gateway so it survives a tunnel outage.
///
/// Deliberately has NO credential field. The upstream credential lives only in
/// process memory (see `gateway::router::CredentialStore`), because a gateway
/// crash breaks Claude Code's localhost connection anyway — the queued request
/// is already dead, so there is nothing worth persisting.
#[derive(Clone, Debug, PartialEq)]
pub struct JournaledRequest {
    pub request_id: RequestId,
    pub session_id: Option<String>,
    pub agent_id: Option<String>,
    pub parent_agent_id: Option<String>,
    pub method: String,
    pub path: String,
    pub headers: Headers,
    pub body: String,
    pub body_hash: String,
    pub last_emitted_server_seq: u64,
    /// False while the request is queued during an outage and `start_request`
    /// has not yet been transmitted.
    pub sent_upstream: bool,
}

pub struct Journal {
    pool: SqlitePool,
}

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS requests (
    request_id              TEXT PRIMARY KEY,
    session_id              TEXT,
    agent_id                TEXT,
    parent_agent_id         TEXT,
    method                  TEXT NOT NULL,
    path                    TEXT NOT NULL,
    headers                 TEXT NOT NULL,
    body                    TEXT NOT NULL,
    body_hash               TEXT NOT NULL,
    last_emitted_server_seq INTEGER NOT NULL DEFAULT 0,
    sent_upstream           INTEGER NOT NULL DEFAULT 0,
    terminal_status         TEXT,
    created_at              TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE TABLE IF NOT EXISTS pending_cancels (
    request_id TEXT PRIMARY KEY,
    reason     TEXT NOT NULL
);
"#;

impl Journal {
    pub async fn open(path: &Path) -> anyhow::Result<Self> {
        let opts = SqliteConnectOptions::from_str(&format!("sqlite://{}", path.display()))
            .context("building sqlite options")?
            .create_if_missing(true)
            // Same reasoning as EventLog::open: WAL lets readers proceed
            // during a write, and busy_timeout makes genuine contention
            // across this pool's multiple connections queue instead of
            // failing immediately with "database is locked".
            .journal_mode(sqlx::sqlite::SqliteJournalMode::Wal)
            .busy_timeout(std::time::Duration::from_secs(5));
        let pool = SqlitePoolOptions::new().max_connections(4).connect_with(opts).await?;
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

    pub async fn record_request(&self, r: &JournaledRequest) -> anyhow::Result<()> {
        let headers = serde_json::to_string(&r.headers)?;
        sqlx::query(
            "INSERT INTO requests
             (request_id, session_id, agent_id, parent_agent_id, method, path,
              headers, body, body_hash, last_emitted_server_seq, sent_upstream)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)
             ON CONFLICT(request_id) DO NOTHING",
        )
        .bind(r.request_id.as_str())
        .bind(&r.session_id)
        .bind(&r.agent_id)
        .bind(&r.parent_agent_id)
        .bind(&r.method)
        .bind(&r.path)
        .bind(headers)
        .bind(&r.body)
        .bind(&r.body_hash)
        .bind(r.last_emitted_server_seq as i64)
        .bind(r.sent_upstream as i64)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn load_active(&self) -> anyhow::Result<Vec<JournaledRequest>> {
        let rows = sqlx::query(
            "SELECT request_id, session_id, agent_id, parent_agent_id, method, path,
                    headers, body, body_hash, last_emitted_server_seq, sent_upstream
             FROM requests WHERE terminal_status IS NULL ORDER BY created_at",
        )
        .fetch_all(&self.pool)
        .await?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let headers: Headers = serde_json::from_str(row.get::<String, _>("headers").as_str())?;
            out.push(JournaledRequest {
                request_id: RequestId::from_string(row.get("request_id")),
                session_id: row.get("session_id"),
                agent_id: row.get("agent_id"),
                parent_agent_id: row.get("parent_agent_id"),
                method: row.get("method"),
                path: row.get("path"),
                headers,
                body: row.get("body"),
                body_hash: row.get("body_hash"),
                last_emitted_server_seq: row.get::<i64, _>("last_emitted_server_seq") as u64,
                sent_upstream: row.get::<i64, _>("sent_upstream") != 0,
            });
        }
        Ok(out)
    }

    pub async fn set_last_emitted(&self, id: &RequestId, seq: u64) -> anyhow::Result<()> {
        sqlx::query("UPDATE requests SET last_emitted_server_seq = ?2 WHERE request_id = ?1")
            .bind(id.as_str())
            .bind(seq as i64)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn mark_sent_upstream(&self, id: &RequestId) -> anyhow::Result<()> {
        sqlx::query("UPDATE requests SET sent_upstream = 1 WHERE request_id = ?1")
            .bind(id.as_str())
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn mark_terminal(&self, id: &RequestId, status: &str) -> anyhow::Result<()> {
        sqlx::query("UPDATE requests SET terminal_status = ?2 WHERE request_id = ?1")
            .bind(id.as_str())
            .bind(status)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn queue_cancel(&self, id: &RequestId, reason: &str) -> anyhow::Result<()> {
        sqlx::query(
            "INSERT INTO pending_cancels (request_id, reason) VALUES (?1, ?2)
             ON CONFLICT(request_id) DO UPDATE SET reason = ?2",
        )
        .bind(id.as_str())
        .bind(reason)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn pending_cancels(&self) -> anyhow::Result<Vec<(RequestId, String)>> {
        let rows = sqlx::query("SELECT request_id, reason FROM pending_cancels")
            .fetch_all(&self.pool)
            .await?;
        Ok(rows
            .into_iter()
            .map(|r| (RequestId::from_string(r.get("request_id")), r.get("reason")))
            .collect())
    }

    pub async fn clear_cancel(&self, id: &RequestId) -> anyhow::Result<()> {
        sqlx::query("DELETE FROM pending_cancels WHERE request_id = ?1")
            .bind(id.as_str())
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Remove a request entirely. Used when Claude Code cancels a request that
    /// was queued during an outage and never reached the relay — there is no
    /// upstream state to reconcile, so it should never be sent at all.
    pub async fn forget(&self, id: &RequestId) -> anyhow::Result<()> {
        sqlx::query("DELETE FROM requests WHERE request_id = ?1")
            .bind(id.as_str())
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Whole-file dump used by the credential-at-rest audit test.
    pub async fn dump_all_text(&self) -> anyhow::Result<String> {
        let rows = sqlx::query("SELECT headers, body, body_hash FROM requests")
            .fetch_all(&self.pool)
            .await?;
        let mut s = String::new();
        for r in rows {
            s.push_str(&r.get::<String, _>("headers"));
            s.push_str(&r.get::<String, _>("body"));
            s.push_str(&r.get::<String, _>("body_hash"));
        }
        Ok(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(id: &str) -> JournaledRequest {
        JournaledRequest {
            request_id: RequestId::from_string(id.into()),
            session_id: Some("sess_a".into()),
            agent_id: None,
            parent_agent_id: None,
            method: "POST".into(),
            path: "/v1/messages".into(),
            headers: vec![("anthropic-version".into(), "2023-06-01".into())],
            body: r#"{"model":"claude-opus-5","stream":true}"#.into(),
            body_hash: "sha256:abc".into(),
            last_emitted_server_seq: 0,
            sent_upstream: false,
        }
    }

    #[tokio::test]
    async fn round_trips_a_request() {
        let j = Journal::open_memory().await.unwrap();
        let r = sample("req_1");
        j.record_request(&r).await.unwrap();
        let active = j.load_active().await.unwrap();
        assert_eq!(active, vec![r]);
    }

    #[tokio::test]
    async fn record_is_idempotent_on_request_id() {
        let j = Journal::open_memory().await.unwrap();
        j.record_request(&sample("req_1")).await.unwrap();
        j.record_request(&sample("req_1")).await.unwrap();
        assert_eq!(j.load_active().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn tracks_last_emitted_sequence() {
        let j = Journal::open_memory().await.unwrap();
        j.record_request(&sample("req_1")).await.unwrap();
        j.set_last_emitted(&RequestId::from_string("req_1".into()), 418)
            .await
            .unwrap();
        let active = j.load_active().await.unwrap();
        assert_eq!(active[0].last_emitted_server_seq, 418);
    }

    #[tokio::test]
    async fn terminal_requests_drop_out_of_active() {
        let j = Journal::open_memory().await.unwrap();
        j.record_request(&sample("req_1")).await.unwrap();
        j.mark_terminal(&RequestId::from_string("req_1".into()), "completed")
            .await
            .unwrap();
        assert!(j.load_active().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn queues_and_clears_cancellations() {
        let j = Journal::open_memory().await.unwrap();
        let id = RequestId::from_string("req_1".into());
        j.queue_cancel(&id, "client_disconnected").await.unwrap();
        let pending = j.pending_cancels().await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].1, "client_disconnected");
        j.clear_cancel(&id).await.unwrap();
        assert!(j.pending_cancels().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn forget_removes_a_never_sent_request() {
        let j = Journal::open_memory().await.unwrap();
        j.record_request(&sample("req_1")).await.unwrap();
        j.forget(&RequestId::from_string("req_1".into())).await.unwrap();
        assert!(j.load_active().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn mark_sent_upstream_flips_the_flag() {
        let j = Journal::open_memory().await.unwrap();
        j.record_request(&sample("req_1")).await.unwrap();
        assert!(!j.load_active().await.unwrap()[0].sent_upstream);
        j.mark_sent_upstream(&RequestId::from_string("req_1".into()))
            .await
            .unwrap();
        assert!(j.load_active().await.unwrap()[0].sent_upstream);
    }
}

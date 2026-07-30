use anyhow::Context;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct Config {
    pub gateway_bind: SocketAddr,
    pub relay_bind: SocketAddr,
    pub relay_url: String,
    /// Cadence of keepalive `ping` events emitted to Claude Code while the
    /// local/cloud link is down. Default validated by the Phase 0 spike.
    pub ping_interval: Duration,
    /// How long a terminal request's event log is retained before purge.
    pub retention: Duration,
    pub journal_path: PathBuf,
    pub eventlog_path: PathBuf,
    pub device_key_path: PathBuf,
    /// Per-request in-memory queue depth before spilling to the journal.
    pub queue_limit: usize,
}

impl Default for Config {
    fn default() -> Self {
        let dir = default_state_dir();
        Self {
            gateway_bind: "127.0.0.1:7345".parse().unwrap(),
            relay_bind: "0.0.0.0:8443".parse().unwrap(),
            relay_url: "ws://127.0.0.1:8443/link".into(),
            ping_interval: Duration::from_secs(15),
            retention: Duration::from_secs(3600),
            journal_path: dir.join("gateway.db"),
            eventlog_path: dir.join("relay.db"),
            device_key_path: dir.join("device.ed25519"),
            queue_limit: 256,
        }
    }
}

fn default_state_dir() -> PathBuf {
    std::env::var_os("MOSHLLM_STATE_DIR")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".moshllm")))
        .unwrap_or_else(|| PathBuf::from(".moshllm"))
}

impl Config {
    pub fn from_env() -> anyhow::Result<Self> {
        let mut c = Self::default();
        if let Ok(v) = std::env::var("MOSHLLM_GATEWAY_BIND") {
            c.gateway_bind = v.parse().context("MOSHLLM_GATEWAY_BIND is not a socket address")?;
        }
        if let Ok(v) = std::env::var("MOSHLLM_RELAY_BIND") {
            c.relay_bind = v.parse().context("MOSHLLM_RELAY_BIND is not a socket address")?;
        }
        if let Ok(v) = std::env::var("MOSHLLM_RELAY_URL") {
            c.relay_url = v;
        }
        if let Ok(v) = std::env::var("MOSHLLM_PING_SECS") {
            c.ping_interval =
                Duration::from_secs(v.parse().context("MOSHLLM_PING_SECS is not an integer")?);
        }
        if let Ok(v) = std::env::var("MOSHLLM_RETENTION_SECS") {
            c.retention =
                Duration::from_secs(v.parse().context("MOSHLLM_RETENTION_SECS is not an integer")?);
        }
        if let Ok(v) = std::env::var("MOSHLLM_QUEUE_LIMIT") {
            c.queue_limit = v.parse().context("MOSHLLM_QUEUE_LIMIT is not an integer")?;
        }
        Ok(c)
    }

    /// Create the state directory for whichever paths this process will use.
    pub fn ensure_state_dir(&self) -> anyhow::Result<()> {
        if let Some(parent) = self.journal_path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("creating state dir {}", parent.display()))?;
        }
        Ok(())
    }
}

use anyhow::Context;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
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
    ///
    /// The directory holds `gateway.db`/`relay.db` (journaled prompts and
    /// model responses) and the device private key, so on Unix it is created
    /// (or, for the default `~/.moshllm` layout, corrected) to `0o700` —
    /// nothing else on the machine can even traverse into it, regardless of
    /// what mode the files inside end up with (sqlite's `-wal`/`-shm`
    /// sidecars in particular are outside our control).
    ///
    /// We only touch the mode when we know we own the directory's semantics:
    /// either we just created it, or it is the default `~/.moshllm` path. An
    /// explicit `MOSHLLM_STATE_DIR` that already existed (e.g. a shared
    /// directory like `/tmp/foo`) is left alone — forcibly narrowing a
    /// directory the operator pointed us at, and did not ask us to create,
    /// would be surprising and potentially break other uses of that path.
    pub fn ensure_state_dir(&self) -> anyhow::Result<()> {
        if let Some(parent) = self.journal_path.parent() {
            let already_existed = parent.exists();
            secure_new_dir(parent)?;

            // secure_new_dir only chmods directories it just created. If
            // this is the app-managed default path (no operator-supplied
            // MOSHLLM_STATE_DIR override) and it already existed from a
            // previous run, correct it too — we exclusively own that
            // path's semantics. An override that already existed is left
            // alone, since we do not own what else might depend on its mode.
            #[cfg(unix)]
            if already_existed && std::env::var_os("MOSHLLM_STATE_DIR").is_none() {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700))
                    .with_context(|| format!("restricting permissions on {}", parent.display()))?;
            }
        }
        Ok(())
    }
}

/// Create `path` if absent, and if we created it, restrict it to owner-only.
///
/// Directory mode is the enforcement point for everything inside: SQLite gives
/// no mode option and creates -wal/-shm sidecars at runtime, so per-file chmod
/// is unwinnable. Only chmods directories we just created — never one that
/// already existed, whose semantics we do not own. Callers that also want an
/// already-existing default path corrected (e.g. `ensure_state_dir`'s
/// `MOSHLLM_STATE_DIR` handling) do that themselves on top of this.
pub(crate) fn secure_new_dir(path: &Path) -> anyhow::Result<()> {
    let already_existed = path.exists();
    std::fs::create_dir_all(path)
        .with_context(|| format!("creating directory {}", path.display()))?;

    #[cfg(unix)]
    if !already_existed {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
            .with_context(|| format!("restricting permissions on {}", path.display()))?;
    }
    #[cfg(not(unix))]
    let _ = already_existed;

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn unique_temp_dir() -> PathBuf {
        let suffix = format!(
            "{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        );
        std::env::temp_dir().join(format!("moshllm-config-test-{suffix}"))
    }

    #[cfg(unix)]
    #[test]
    fn state_dir_is_created_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let dir = unique_temp_dir();
        let cfg = Config {
            journal_path: dir.join("gateway.db"),
            eventlog_path: dir.join("relay.db"),
            device_key_path: dir.join("device.ed25519"),
            ..Config::default()
        };
        cfg.ensure_state_dir().unwrap();
        let mode = std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700, "state dir must not be group- or world-accessible");
    }
}

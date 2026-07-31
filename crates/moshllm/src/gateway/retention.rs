use crate::gateway::journal::Journal;
use std::sync::Arc;
use std::time::Duration;

/// Periodically purge terminal requests past the retention window from the
/// gateway's local journal. Mirrors `relay::retention::spawn` exactly --
/// same 60s tick, same "0 purged is silent, N purged is `info`, an error is
/// `error`" logging shape -- so the two sides of the system behave
/// identically and there is exactly one pattern to reason about.
///
/// I2 (final review): before this existed, only the relay side was swept.
/// The gateway's journal marked requests terminal but never deleted them, so
/// full request bodies -- the user's prompts and source code -- accumulated
/// on the laptop's disk forever, breaking the local half of the retention
/// commitment spec §9.3 makes (configurable local *and* cloud retention,
/// explicitly because these bodies are sensitive).
pub fn spawn(journal: Arc<Journal>, retention: Duration) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(60));
        loop {
            ticker.tick().await;
            match journal.purge_expired(retention).await {
                Ok(0) => {}
                Ok(n) => tracing::info!(purged = n, "gateway retention sweep"),
                Err(e) => tracing::error!(error = %e, "gateway retention sweep failed"),
            }
        }
    });
}

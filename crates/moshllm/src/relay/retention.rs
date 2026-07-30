use crate::relay::eventlog::EventLog;
use std::sync::Arc;
use std::time::Duration;

/// Periodically purge terminal requests past the retention window. Active
/// requests are never touched, so a long outage cannot lose the log the gateway
/// is about to resume from.
pub fn spawn(log: Arc<EventLog>, retention: Duration) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(60));
        loop {
            ticker.tick().await;
            match log.purge_expired(retention).await {
                Ok(0) => {}
                Ok(n) => tracing::info!(purged = n, "retention sweep"),
                Err(e) => tracing::error!(error = %e, "retention sweep failed"),
            }
        }
    });
}

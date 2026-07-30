use moshllm::relay::eventlog::EventLog;
use moshllm_proto::{RequestId, TerminalStatus};
use std::time::Duration;

#[tokio::test]
async fn sweep_purges_terminal_requests_but_keeps_active_ones() {
    let log = EventLog::open_memory().await.unwrap();
    let done = RequestId::from_string("req_done".into());
    let live = RequestId::from_string("req_live".into());

    log.create_request(&done, "sha256:a", &vec![], "{}", "c").await.unwrap();
    log.create_request(&live, "sha256:b", &vec![], "{}", "c").await.unwrap();
    let seq = log.append_event(&done, "message_stop", &serde_json::json!({})).await.unwrap();
    log.append_event(&live, "message_start", &serde_json::json!({})).await.unwrap();
    log.mark_terminal(&done, TerminalStatus::Completed, seq, None).await.unwrap();

    let purged = log.purge_expired(Duration::ZERO).await.unwrap();

    assert_eq!(purged, 1, "only the terminal request is eligible");
    assert!(log.events_after(&done, 0).await.unwrap().is_empty());
    assert_eq!(
        log.events_after(&live, 0).await.unwrap().len(),
        1,
        "an active request's log must survive any retention setting — the \
         gateway may be about to resume from it"
    );
}

#[tokio::test]
async fn a_long_retention_keeps_recent_terminal_requests() {
    let log = EventLog::open_memory().await.unwrap();
    let id = RequestId::from_string("req_1".into());
    log.create_request(&id, "sha256:a", &vec![], "{}", "c").await.unwrap();
    let seq = log.append_event(&id, "message_stop", &serde_json::json!({})).await.unwrap();
    log.mark_terminal(&id, TerminalStatus::Completed, seq, None).await.unwrap();

    assert_eq!(log.purge_expired(Duration::from_secs(3600)).await.unwrap(), 0);
    assert_eq!(log.events_after(&id, 0).await.unwrap().len(), 1);
}

// Full-stack cancellation coverage uses the in-process harness built in
// Task 16, which starts a stub Anthropic, a relay, and a gateway. The first
// test below only pins down one `Journal`-level guarantee that Task 7's
// `queues_and_clears_cancellations` doesn't: that `forget` leaves the cancel
// queue untouched, so the never-sent path can't accidentally also queue a
// cancel. The second and third tests are the C2/final-review money case:
// `client_disconnect_during_an_outage_cancels_the_upstream_task_on_reconnect`
// drives `http.rs`'s real disconnect branch (a genuine dropped `reqwest`
// response, not a direct `Journal` call) through an outage and reconnect,
// and asserts the abandoned upstream task actually STOPS being driven, not
// merely that a `cancel_request` frame was sent.
mod harness;

use harness::Harness;
use moshllm::gateway::journal::{Journal, JournaledRequest};
use moshllm_proto::{RequestId, TerminalStatus};
use std::time::Duration;

fn sample(id: &str, sent_upstream: bool) -> JournaledRequest {
    JournaledRequest {
        request_id: RequestId::from_string(id.into()),
        session_id: None,
        agent_id: None,
        parent_agent_id: None,
        method: "POST".into(),
        path: "/v1/messages".into(),
        headers: vec![],
        body: "{}".into(),
        body_hash: "sha256:a".into(),
        last_emitted_server_seq: 0,
        sent_upstream,
    }
}

#[tokio::test]
async fn a_never_sent_request_is_forgotten_and_never_queued_for_cancel() {
    let j = Journal::open_memory().await.unwrap();
    let id = RequestId::from_string("req_never_sent".into());
    j.record_request(&sample("req_never_sent", false)).await.unwrap();

    // Stands in for the gateway's decision on this branch — see module doc.
    j.forget(&id).await.unwrap();

    assert!(j.load_active().await.unwrap().is_empty(), "request removed");
    assert!(
        j.pending_cancels().await.unwrap().is_empty(),
        "forget must not leave a cancel queued behind it — sending one would \
         open and pay for an abandoned upstream request the relay never saw"
    );
}

fn delta(marker: &str) -> String {
    format!(
        "event: content_block_delta\n\
         data: {{\"type\":\"content_block_delta\",\"marker\":\"{marker}\"}}\n\n"
    )
}

/// Poll a synchronous condition. Same shape as `outage.rs`'s helper of the
/// same name.
async fn poll_until(deadline: Duration, mut cond: impl FnMut() -> bool) -> bool {
    let deadline = tokio::time::Instant::now() + deadline;
    loop {
        if cond() {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return cond();
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Same as `poll_until`, but for a condition that itself needs to `.await`
/// (e.g. a `Journal`/`EventLog` read) rather than a plain synchronous check.
async fn poll_until_async<F, Fut>(deadline: Duration, mut cond: F) -> bool
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + deadline;
    loop {
        if cond().await {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return cond().await;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// The money case (C2, final review) plus the "real disconnect branch"
/// requirement (harness requirement #7, tracked and tested zero times before
/// this fix), driven together as one scenario: a request that reached the
/// relay and started billing, cancelled by a real Claude Code disconnect
/// *during* an outage, must -- on reconnect -- produce exactly one
/// `cancel_request` AND actually stop the abandoned upstream task, not just
/// mark it cancelled while it keeps running and eventually overwrites that
/// with `Completed` (the structural invariant violation C2 describes).
///
/// Drives `gateway::http::ping_wrapped`'s real disconnect branch by actually
/// dropping a live `reqwest::Response` mid-stream -- not by calling
/// `Journal::queue_cancel` directly, which is what `tests/cancel.rs` used to
/// admit (in its own former header) that it did not do. `sent_upstream` is
/// confirmed via the journal (not just "the stub saw a call") before the
/// outage starts, so the disconnect provably takes the `queue_cancel` branch
/// rather than the never-sent `forget` branch.
#[tokio::test]
async fn client_disconnect_during_an_outage_cancels_the_upstream_task_on_reconnect() {
    let mut h = Harness::start().await;
    let client = reqwest::Client::new();

    let resp = client
        .post(format!("{}/v1/messages", h.gateway_url))
        .header("authorization", "Bearer test-token")
        .header("anthropic-version", "2023-06-01")
        .body(r#"{"model":"claude-opus-5","stream":true}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);
    let id = RequestId::from_string(
        resp.headers()["x-moshllm-request-id"].to_str().unwrap().to_string(),
    );

    // Confirm this request genuinely reached the relay and opened a real,
    // billed upstream connection -- the "reached the relay" half of the
    // money case -- and that the gateway's journal has recorded the ack for
    // real (not just that the stub's call counter incremented, which races
    // the ack's own delivery back to the gateway over the same link).
    assert!(
        poll_until(Duration::from_secs(3), || h.anthropic.call_count() == 1).await,
        "upstream request never opened"
    );
    assert!(
        poll_until_async(Duration::from_secs(3), || async {
            h.gateway_journal
                .load_active()
                .await
                .unwrap()
                .iter()
                .any(|r| r.request_id == id && r.sent_upstream)
        })
        .await,
        "gateway journal never observed a real RequestAck for this request"
    );

    // Positive control: content actually flows and is recorded before
    // anything is cancelled, so the "stopped being driven" assertion below
    // proves something stopped rather than nothing having started.
    h.anthropic.emit_to(0, &delta("before-cancel"));
    assert!(
        poll_until_async(Duration::from_secs(3), || async {
            !h.relay_log.events_after(&id, 0).await.unwrap().is_empty()
        })
        .await,
        "the pre-cancel event was never recorded by the relay"
    );

    // The outage. `resp` is dropped WHILE the link is down, so
    // `ping_wrapped` takes the `queue_cancel` branch (link down, sent
    // upstream) rather than sending `cancel_request` immediately.
    h.drop_link();
    assert!(
        poll_until(Duration::from_secs(3), || !h.link_connected()).await,
        "gateway<->relay link never actually went down"
    );
    drop(resp); // the real disconnect: Claude Code hangs up mid-outage

    assert!(
        poll_until_async(Duration::from_secs(3), || async {
            h.gateway_journal.pending_cancels().await.unwrap().iter().any(|(rid, _)| *rid == id)
        })
        .await,
        "the gateway's real disconnect branch never queued a cancel for this request"
    );

    // Reconnect: inbound.rs's reconciliation loop resends this request
    // (still `active` in the journal -- `queue_cancel` does not itself mark
    // it terminal) as a `resume_request`, then flushes the queued cancel as
    // exactly one `cancel_request` right behind it.
    h.restore_link().await;

    assert!(
        poll_until_async(Duration::from_secs(3), || async {
            h.gateway_journal.pending_cancels().await.unwrap().is_empty()
        })
        .await,
        "the queued cancel was never flushed after reconnect"
    );
    assert!(
        poll_until_async(Duration::from_secs(3), || async {
            matches!(
                h.relay_log.terminal_status(&id).await.unwrap(),
                Some(t) if t.status == TerminalStatus::Canceled
            )
        })
        .await,
        "the relay never marked this request Canceled after the flushed cancel_request"
    );

    let events_at_cancel = h.relay_log.events_after(&id, 0).await.unwrap().len();

    // THE MONEY ASSERTION: the abandoned upstream task must have actually
    // stopped being driven, not merely have had a frame sent at it. If C2
    // were still broken (tasks not found because they were per-connection),
    // `CancelRequest`'s `tasks.remove` would find nothing, `abort()` would
    // never run, and the stub's stream would still be attached to a live
    // `upstream::run` task that keeps appending events here -- and would,
    // sooner or later, call `mark_terminal(Completed)` and silently
    // overwrite the `Canceled` status just confirmed above.
    h.anthropic.emit_to(0, &delta("after-cancel-must-be-ignored"));
    tokio::time::sleep(Duration::from_millis(300)).await;

    assert_eq!(
        h.relay_log.events_after(&id, 0).await.unwrap().len(),
        events_at_cancel,
        "the upstream task kept recording events after cancellation -- it was never aborted"
    );
    assert!(
        matches!(
            h.relay_log.terminal_status(&id).await.unwrap(),
            Some(t) if t.status == TerminalStatus::Canceled
        ),
        "a live upstream task overwrote Canceled with a later terminal status"
    );
}

// Full-stack cancellation coverage requires the in-process harness built in
// Task 16, which starts a stub Anthropic, a relay, and a gateway — including
// exercising `http.rs`'s actual `never_sent` branch logic, which nothing here
// touches. This test only pins down one `Journal`-level guarantee that Task
// 7's `queues_and_clears_cancellations` doesn't: that `forget` leaves the
// cancel queue untouched, so the never-sent path can't accidentally also
// queue a cancel.
use moshllm::gateway::journal::{Journal, JournaledRequest};
use moshllm_proto::RequestId;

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

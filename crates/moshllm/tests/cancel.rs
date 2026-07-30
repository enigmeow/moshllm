// Full-stack cancellation coverage requires the in-process harness built in
// Task 16, which starts a stub Anthropic, a relay, and a gateway. This test
// asserts the decision logic that the harness exercises.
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

    // The gateway's decision: never reached the relay, so drop it entirely.
    j.forget(&id).await.unwrap();

    assert!(j.load_active().await.unwrap().is_empty(), "request removed");
    assert!(
        j.pending_cancels().await.unwrap().is_empty(),
        "no cancel should be queued for a request the relay never saw — \
         sending one would open and pay for an abandoned upstream request"
    );
}

#[tokio::test]
async fn an_already_sent_request_queues_a_cancel_instead() {
    let j = Journal::open_memory().await.unwrap();
    let id = RequestId::from_string("req_sent".into());
    j.record_request(&sample("req_sent", true)).await.unwrap();

    j.queue_cancel(&id, "client_disconnected").await.unwrap();

    let pending = j.pending_cancels().await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].0, id);
}

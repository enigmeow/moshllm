use moshllm_proto::{Credential, RequestId};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

struct Entry {
    tx: mpsc::Sender<String>,
    last_emitted_server_seq: u64,
    /// In memory ONLY. Never written to the journal.
    credential: Option<Credential>,
}

/// Maps `request_id` to the SSE writer for that Claude Code response, plus the
/// replay cursor and the in-memory credential.
#[derive(Clone, Default)]
pub struct Router {
    inner: Arc<Mutex<HashMap<RequestId, Entry>>>,
}

impl Router {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a request and return the receiver the HTTP handler streams from.
    /// `queue_limit` bounds the per-request buffer so a slow reader cannot stall
    /// unrelated streams.
    pub fn register(
        &self,
        id: RequestId,
        credential: Option<Credential>,
        queue_limit: usize,
    ) -> mpsc::Receiver<String> {
        let (tx, rx) = mpsc::channel(queue_limit);
        self.inner.lock().unwrap().insert(
            id,
            Entry { tx, last_emitted_server_seq: 0, credential },
        );
        rx
    }

    /// Try to hand a chunk to this request's writer. Returns false when the
    /// request is unknown or its queue is full — the caller keeps reading the
    /// link either way, which is what isolates a slow consumer.
    pub fn emit(&self, id: &RequestId, chunk: String) -> bool {
        let guard = self.inner.lock().unwrap();
        guard.get(id).map(|e| e.tx.try_send(chunk).is_ok()).unwrap_or(false)
    }

    pub fn set_last_emitted(&self, id: &RequestId, seq: u64) {
        if let Some(e) = self.inner.lock().unwrap().get_mut(id) {
            e.last_emitted_server_seq = seq;
        }
    }

    pub fn last_emitted(&self, id: &RequestId) -> Option<u64> {
        self.inner.lock().unwrap().get(id).map(|e| e.last_emitted_server_seq)
    }

    pub fn credential(&self, id: &RequestId) -> Option<Credential> {
        self.inner.lock().unwrap().get(id).and_then(|e| e.credential.clone())
    }

    pub fn active_ids(&self) -> Vec<RequestId> {
        self.inner.lock().unwrap().keys().cloned().collect()
    }

    pub fn unregister(&self, id: &RequestId) {
        self.inner.lock().unwrap().remove(id);
    }

    pub fn is_active(&self, id: &RequestId) -> bool {
        self.inner.lock().unwrap().contains_key(id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(s: &str) -> RequestId {
        RequestId::from_string(s.into())
    }

    #[tokio::test]
    async fn emits_to_the_registered_receiver() {
        let r = Router::new();
        let mut rx = r.register(id("req_1"), None, 8);
        assert!(r.emit(&id("req_1"), "chunk".into()));
        assert_eq!(rx.recv().await.unwrap(), "chunk");
    }

    #[tokio::test]
    async fn emit_to_an_unknown_request_is_false_not_a_panic() {
        let r = Router::new();
        assert!(!r.emit(&id("req_missing"), "x".into()));
    }

    #[tokio::test]
    async fn a_full_queue_does_not_block_other_requests() {
        let r = Router::new();
        let _slow = r.register(id("req_slow"), None, 1);
        let mut fast_rx = r.register(id("req_fast"), None, 8);

        assert!(r.emit(&id("req_slow"), "a".into()), "first fits");
        assert!(!r.emit(&id("req_slow"), "b".into()), "second overflows");

        // The unrelated stream is unaffected — this is the §17.12 invariant.
        assert!(r.emit(&id("req_fast"), "ok".into()));
        assert_eq!(fast_rx.recv().await.unwrap(), "ok");
    }

    #[tokio::test]
    async fn tracks_the_replay_cursor_per_request() {
        let r = Router::new();
        let _a = r.register(id("req_a"), None, 8);
        let _b = r.register(id("req_b"), None, 8);
        r.set_last_emitted(&id("req_a"), 418);
        assert_eq!(r.last_emitted(&id("req_a")), Some(418));
        assert_eq!(r.last_emitted(&id("req_b")), Some(0), "independent cursors");
    }

    #[tokio::test]
    async fn credential_is_retrievable_while_registered_and_gone_after() {
        let r = Router::new();
        let _rx = r.register(
            id("req_1"),
            Some(Credential::new("Bearer".into(), "tok".into())),
            8,
        );
        assert_eq!(r.credential(&id("req_1")).unwrap().expose(), "tok");
        r.unregister(&id("req_1"));
        assert!(r.credential(&id("req_1")).is_none());
    }

    #[tokio::test]
    async fn active_ids_lists_registered_requests() {
        let r = Router::new();
        let _a = r.register(id("req_a"), None, 8);
        let _b = r.register(id("req_b"), None, 8);
        let mut ids: Vec<String> = r.active_ids().iter().map(|i| i.to_string()).collect();
        ids.sort();
        assert_eq!(ids, vec!["req_a", "req_b"]);
    }
}

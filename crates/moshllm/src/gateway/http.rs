use crate::config::Config;
use crate::gateway::journal::{JournaledRequest, Journal};
use crate::gateway::link::LinkHandle;
use crate::gateway::router::Router as StreamRouter;
use crate::gateway::sse;
use crate::headers::filter_forwardable;
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::{get, post};
use axum::Router;
use moshllm_proto::{body_hash, Frame, RequestId, StartRequest};
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone)]
pub struct GatewayState {
    pub cfg: Config,
    pub journal: Arc<Journal>,
    pub streams: StreamRouter,
    pub link: LinkHandle,
}

pub async fn serve(state: GatewayState) -> anyhow::Result<()> {
    let listener = tokio::net::TcpListener::bind(state.cfg.gateway_bind).await?;
    serve_on(listener, state).await
}

/// Same as `serve`, but on a listener the caller already bound. Lets tests bind
/// port 0 and learn the real address before the server starts, without
/// changing anything about how a request is handled once it arrives.
pub async fn serve_on(
    listener: tokio::net::TcpListener,
    state: GatewayState,
) -> anyhow::Result<()> {
    let app = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/v1/messages", post(messages))
        .route("/v1/messages/count_tokens", post(count_tokens))
        .with_state(state);
    tracing::info!(addr = ?listener.local_addr(), "gateway listening");
    axum::serve(listener, app).await?;
    Ok(())
}

async fn messages(
    State(state): State<GatewayState>,
    headers: HeaderMap,
    body: String,
) -> Response {
    let (fwd, credential) = filter_forwardable(&headers);
    let id = RequestId::new();
    let hash = body_hash(body.as_bytes());

    let journaled = JournaledRequest {
        request_id: id.clone(),
        session_id: header_str(&headers, "x-claude-code-session-id"),
        agent_id: header_str(&headers, "x-claude-code-agent-id"),
        parent_agent_id: header_str(&headers, "x-claude-code-parent-agent-id"),
        method: "POST".into(),
        path: "/v1/messages".into(),
        headers: fwd.clone(),
        body: body.clone(),
        body_hash: hash.clone(),
        last_emitted_server_seq: 0,
        sent_upstream: false,
    };
    if let Err(e) = state.journal.record_request(&journaled).await {
        tracing::error!(error = %e, "journal write failed");
        return Response::builder()
            .status(StatusCode::INTERNAL_SERVER_ERROR)
            .body(Body::empty())
            .unwrap();
    }

    let rx = state.streams.register(id.clone(), credential.clone(), state.cfg.queue_limit);

    // Send now if the link is up; otherwise the reconnect path in Task 14 sends
    // it. Either way the client already has a 200 and gets pings.
    if state.link.is_connected() {
        let frame = Frame::StartRequest(StartRequest {
            request_id: id.clone(),
            claude_code_session_id: journaled.session_id.clone(),
            agent_id: journaled.agent_id.clone(),
            parent_agent_id: journaled.parent_agent_id.clone(),
            client_seq: 1,
            method: "POST".into(),
            path: "/v1/messages".into(),
            headers: fwd,
            body_hash: hash,
            body: serde_json::from_str(&body).unwrap_or(serde_json::Value::Null),
            upstream_credential: credential.unwrap_or_else(|| {
                moshllm_proto::Credential::new("Bearer".into(), String::new())
            }),
        });
        if state.link.send(frame) {
            let _ = state.journal.mark_sent_upstream(&id).await;
        }
    } else {
        tracing::info!(%id, "link down; request accepted and queued");
    }

    let ping = state.cfg.ping_interval;
    let link = state.link.clone();
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/event-stream")
        .header("cache-control", "no-cache")
        .header("x-moshllm-request-id", id.to_string())
        .body(Body::from_stream(ping_wrapped(
            rx,
            ping,
            link,
            state.journal.clone(),
            state.streams.clone(),
            id.clone(),
        )))
        .unwrap()
}

/// Yield chunks from the router, injecting a `ping` whenever `interval` elapses
/// with nothing to send AND the link is down. When the link is up and idle we
/// stay silent, matching Anthropic's own cadence.
///
/// Implemented over a channel plus a spawned pump rather than `async-stream`, to
/// avoid the extra dependency. Also detects client disconnect (`tx.send`
/// failing) and decides how — or whether — to cancel the request. See the
/// module-level notes on the three disconnect outcomes.
fn ping_wrapped(
    mut rx: tokio::sync::mpsc::Receiver<String>,
    interval: Duration,
    link: LinkHandle,
    journal: Arc<Journal>,
    streams: StreamRouter,
    id: RequestId,
) -> tokio_stream::wrappers::ReceiverStream<Result<String, std::io::Error>> {
    let (tx, out_rx) = tokio::sync::mpsc::channel::<Result<String, std::io::Error>>(64);
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.tick().await;
        let client_gone = loop {
            tokio::select! {
                chunk = rx.recv() => match chunk {
                    Some(c) => {
                        if tx.send(Ok(c)).await.is_err() {
                            break true; // Claude Code dropped the response
                        }
                    }
                    None => break false, // request reached a terminal frame
                },
                _ = ticker.tick() => {
                    if !link.is_connected() && tx.send(Ok(sse::PING.to_string())).await.is_err() {
                        break true;
                    }
                }
                // Fires the moment axum drops `out_rx` — i.e. the instant Claude
                // Code closes the connection — without waiting for a chunk or a
                // down-link ping to expose it via a failed `send`. This is the
                // primary detection path; the two `send`-triggered breaks above
                // remain as a fallback that costs nothing and covers whatever
                // this misses.
                _ = tx.closed() => break true,
            }
        };

        if !client_gone {
            streams.unregister(&id);
            return;
        }

        // Claude Code closed the local request. Decide whether the relay needs
        // to hear about it at all.
        let never_sent = journal
            .load_active()
            .await
            .ok()
            .and_then(|active| {
                active.iter().find(|r| r.request_id == id).map(|r| !r.sent_upstream)
            })
            .unwrap_or(false);

        if never_sent {
            // Purely local: the relay has never seen this request, so cancelling
            // means deleting it. Sending cancel_request would be worse than
            // useless — the reconnect path would first have to start it.
            let _ = journal.forget(&id).await;
            tracing::info!(request_id = %id, "client disconnected; queued request dropped locally");
        } else if link.is_connected() {
            link.send(Frame::CancelRequest(moshllm_proto::CancelRequest {
                request_id: id.clone(),
                client_seq: 2,
                reason: "client_disconnected".into(),
            }));
            let _ = journal.mark_terminal(&id, "canceled").await;
        } else {
            let _ = journal.queue_cancel(&id, "client_disconnected").await;
            tracing::info!(request_id = %id, "client disconnected during outage; cancel queued");
        }
        streams.unregister(&id);
    });
    tokio_stream::wrappers::ReceiverStream::new(out_rx)
}

/// Non-streaming. Queued with the same semantics as /v1/messages, but with no
/// ping mechanism available — its effective ceiling is Claude Code's HTTP
/// client timeout, not our reconnect. See design §4.2.
async fn count_tokens(
    State(state): State<GatewayState>,
    headers: HeaderMap,
    body: String,
) -> Response {
    let (fwd, credential) = filter_forwardable(&headers);
    let id = RequestId::new();
    let hash = body_hash(body.as_bytes());

    let journaled = JournaledRequest {
        request_id: id.clone(),
        session_id: header_str(&headers, "x-claude-code-session-id"),
        agent_id: None,
        parent_agent_id: None,
        method: "POST".into(),
        path: "/v1/messages/count_tokens".into(),
        headers: fwd.clone(),
        body: body.clone(),
        body_hash: hash.clone(),
        last_emitted_server_seq: 0,
        sent_upstream: false,
    };
    let _ = state.journal.record_request(&journaled).await;
    let mut rx = state.streams.register(id.clone(), credential.clone(), state.cfg.queue_limit);
    // Covers normal return AND cancellation (client disconnect/timeout drops
    // this handler's future mid-`await`) — see `StreamRegistration`.
    let _registration = StreamRegistration { streams: state.streams.clone(), id: id.clone() };

    if state.link.is_connected() {
        let frame = Frame::StartRequest(StartRequest {
            request_id: id.clone(),
            claude_code_session_id: journaled.session_id.clone(),
            agent_id: None,
            parent_agent_id: None,
            client_seq: 1,
            method: "POST".into(),
            path: "/v1/messages/count_tokens".into(),
            headers: fwd,
            body_hash: hash,
            body: serde_json::from_str(&body).unwrap_or(serde_json::Value::Null),
            upstream_credential: credential.unwrap_or_else(|| {
                moshllm_proto::Credential::new("Bearer".into(), String::new())
            }),
        });
        if state.link.send(frame) {
            let _ = state.journal.mark_sent_upstream(&id).await;
        }
    }

    // Collect until the request reaches a terminal frame, then answer. Bounded
    // by COUNT_TOKENS_TIMEOUT as a resource backstop — see its doc comment.
    let collected = match tokio::time::timeout(COUNT_TOKENS_TIMEOUT, collect_until_closed(&mut rx))
        .await
    {
        Ok(collected) => collected,
        Err(_) => {
            tracing::warn!(%id, "count_tokens timed out waiting for the relay");
            return no_upstream_payload_response();
        }
    };

    // The relay forwards count_tokens' single JSON payload as one event.
    //
    // AMENDED per Phase 0 measurement: never answer 200 with an empty object.
    // Claude Code retries a failed count_tokens on its own (observed: ~10
    // attempts, recovering), so an honest error is strictly better than a
    // plausible lie — a `{}` body could be read as a legitimate token count of
    // zero. The spike's bare `502` with no body was survivable but cost the
    // client two wasted attempts because there was nothing to classify, so
    // return an Anthropic-shaped error body too.
    let payload = collected
        .lines()
        .find_map(|l| l.strip_prefix("data: "))
        .map(|s| s.to_string());

    match payload {
        Some(p) if p.trim() != "{}" && !p.trim().is_empty() => Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "application/json")
            .body(Body::from(p))
            .unwrap(),
        _ => {
            tracing::warn!(%id, "count_tokens produced no upstream payload");
            no_upstream_payload_response()
        }
    }
}

fn header_str(map: &HeaderMap, name: &str) -> Option<String> {
    map.get(name).and_then(|v| v.to_str().ok()).map(|s| s.to_string())
}

/// Guarantees `Router::unregister` runs when `count_tokens` exits by any path —
/// normal return, or the handler's future being dropped mid-`await` because
/// Claude Code disconnected or the request timed out. Without this, only the
/// normal-return path unregistered, so a cancelled request orphaned its
/// `Router` entry (including its in-memory credential) until some unrelated
/// terminal frame happened to remove it, and left the journal row `active` so
/// a later reconnect redispatched it as a fresh, real upstream call for a
/// client that had already left.
///
/// `Router::unregister` is synchronous, so a plain `Drop` impl is sufficient —
/// there is no async-drop problem to work around.
///
/// Deliberately NOT used by `/v1/messages`: that handler hands its `rx` to the
/// spawned pump in `ping_wrapped`, which outlives the handler on purpose. A
/// guard scoped to `messages` would fire the moment the handler returns —
/// right after spawning the pump — dropping the `Router` entry's `Sender` and
/// ending the SSE stream immediately after headers are sent.
struct StreamRegistration {
    streams: StreamRouter,
    id: RequestId,
}

impl Drop for StreamRegistration {
    fn drop(&mut self) {
        self.streams.unregister(&self.id);
    }
}

/// Resource backstop for `count_tokens`'s collection loop, not a functional
/// timeout competing with the client's own patience. Phase 0 measured Claude
/// Code abandoning a ping-only stream at ~295s, and its `count_tokens`
/// reactions are much faster than that, so 5 minutes sits well beyond any
/// observed client behavior. This only fires when the client stays connected
/// and the relay never answers at all — the design deliberately queues
/// `count_tokens` during an outage rather than failing it fast, so this must
/// not be shortened to something that could trip during a legitimate
/// outage-and-reconnect.
const COUNT_TOKENS_TIMEOUT: Duration = Duration::from_secs(300);

async fn collect_until_closed(rx: &mut tokio::sync::mpsc::Receiver<String>) -> String {
    let mut collected = String::new();
    while let Some(chunk) = rx.recv().await {
        collected.push_str(&chunk);
    }
    collected
}

/// The Anthropic-shaped `502` returned whenever `count_tokens` has no honest
/// answer to give — no upstream payload arrived, or the wait for one timed
/// out. Both cases share this response so the client sees one consistent
/// failure shape to retry against. Callers log the specific reason before
/// calling this.
fn no_upstream_payload_response() -> Response {
    let body = serde_json::json!({
        "type": "error",
        "error": {
            "type": "api_error",
            "message": "moshllm: upstream token count unavailable"
        }
    });
    Response::builder()
        .status(StatusCode::BAD_GATEWAY)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap()
}

#[cfg(test)]
mod stream_registration_tests {
    use super::*;

    fn id(s: &str) -> RequestId {
        RequestId::from_string(s.into())
    }

    #[tokio::test]
    async fn unregisters_on_normal_drop() {
        let streams = StreamRouter::new();
        let req = id("req_1");
        let _rx = streams.register(req.clone(), None, 8);
        assert!(streams.is_active(&req));

        {
            let _guard = StreamRegistration { streams: streams.clone(), id: req.clone() };
        }

        assert!(!streams.is_active(&req), "guard must unregister when it goes out of scope");
    }

    /// Reproduces the defect this guard fixes: a client disconnect or timeout
    /// drops the handler's future mid-`await`, the same way `tokio::task
    /// ::JoinHandle::abort` drops a running task's future. Before the guard
    /// existed, only `count_tokens`'s normal-return path called `unregister`,
    /// so this exact scenario orphaned the `Router` entry (and its in-memory
    /// credential) indefinitely.
    #[tokio::test]
    async fn unregisters_even_when_cancelled_mid_await() {
        let streams = StreamRouter::new();
        let req = id("req_1");
        let _rx = streams.register(req.clone(), None, 8);
        assert!(streams.is_active(&req));

        let task_streams = streams.clone();
        let task_id = req.clone();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            let _guard = StreamRegistration { streams: task_streams, id: task_id };
            let _ = started_tx.send(());
            // Stands in for `collect_until_closed` awaiting a relay that
            // never answers -- exactly what gets cancelled on client
            // disconnect or timeout in the real handler.
            std::future::pending::<()>().await;
        });

        started_rx.await.expect("task reached the guard before pending await");
        handle.abort();
        let _ = handle.await;

        assert!(!streams.is_active(&req), "cancellation must still run the guard's Drop");
    }
}

#[cfg(test)]
mod ping_wrapped_tests {
    use super::*;
    use crate::auth::device::DeviceKey;

    fn id(s: &str) -> RequestId {
        RequestId::from_string(s.into())
    }

    /// A `LinkHandle` whose reconnect loop can never succeed (port 1 refuses
    /// immediately on loopback), so `is_connected()` stays false for the life
    /// of the test. Its state is irrelevant to what this test checks — the
    /// sample request is never-sent, so `ping_wrapped` takes the `forget`
    /// branch regardless of link status. It exists only because `ping_wrapped`
    /// needs a real `LinkHandle` value; there is no lighter constructor.
    fn doomed_link() -> LinkHandle {
        let tmp = std::env::temp_dir()
            .join(format!("moshllm-ping-wrapped-test-{}", RequestId::new()));
        std::fs::create_dir_all(&tmp).unwrap();
        let cfg = Config { relay_url: "ws://127.0.0.1:1/link".into(), ..Config::default() };
        let key = Arc::new(DeviceKey::load_or_create(&tmp.join("device.ed25519")).unwrap());
        let (inbound_tx, _inbound_rx) = tokio::sync::mpsc::channel(8);
        let (connected_tx, _connected_rx) = tokio::sync::watch::channel(false);
        LinkHandle::spawn(cfg, key, inbound_tx, connected_tx)
    }

    /// Proves detection does not depend on ever attempting a `send`: the ping
    /// interval is set far longer than the test, and the request is never
    /// sent upstream so no chunk ever arrives from the relay either. The only
    /// way `ping_wrapped` can notice the client left is the `tx.closed()` arm
    /// added to its `select!`.
    #[tokio::test]
    async fn a_disconnect_with_no_traffic_at_all_is_still_detected() {
        let streams = StreamRouter::new();
        let req = id("req_disc");
        let rx = streams.register(req.clone(), None, 8);

        let journal = Arc::new(Journal::open_memory().await.unwrap());
        journal
            .record_request(&JournaledRequest {
                request_id: req.clone(),
                session_id: None,
                agent_id: None,
                parent_agent_id: None,
                method: "POST".into(),
                path: "/v1/messages".into(),
                headers: vec![],
                body: "{}".into(),
                body_hash: "sha256:a".into(),
                last_emitted_server_seq: 0,
                sent_upstream: false,
            })
            .await
            .unwrap();

        let stream = ping_wrapped(
            rx,
            Duration::from_secs(60),
            doomed_link(),
            journal.clone(),
            streams.clone(),
            req.clone(),
        );

        // Nothing ever polls this stream, exactly like axum dropping the
        // response body the instant Claude Code closes the connection —
        // before a single chunk or ping was ever due.
        drop(stream);

        let detected = tokio::time::timeout(Duration::from_secs(2), async {
            while streams.is_active(&req) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;

        assert!(
            detected.is_ok(),
            "disconnect must be detected via tx.closed(), with no send ever attempted"
        );
        assert!(
            journal.load_active().await.unwrap().is_empty(),
            "a never-sent request must be forgotten once disconnect is detected"
        );
    }
}

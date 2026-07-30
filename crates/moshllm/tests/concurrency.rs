//! Acceptance tests per Task 18: §17.11 (twenty concurrent streams) and
//! §17.12 (a slow/blocked consumer must not starve its neighbours). See
//! `.superpowers/sdd/.../task-18-brief.md`.
//!
//! A note on `a_blocked_readers_full_queue_...` below: `Router` already has a
//! unit test for the full-queue-does-not-block-others shape
//! (`gateway::router::tests::a_full_queue_does_not_block_other_requests`).
//! Re-running that same shape at `Router` scope with 20 entries instead of 2
//! would not exercise anything new -- a `HashMap` with 20 keys instead of 2
//! is not a materially different code path. What the existing unit test
//! (and a hypothetical scaled-up copy of it) cannot see is `inbound.rs`'s
//! actual production wiring: the conditional `if streams.emit(...) {
//! streams.set_last_emitted(...) }` that only advances the cursor when
//! delivery genuinely succeeded, and the fact that a single frame-processing
//! task serves every request's `ServerEvent`s. So this test drives
//! `gateway::inbound::spawn` directly instead of `Router` alone.

mod harness;

use harness::Harness;
use moshllm::gateway::router::Router;
use moshllm_proto::{Credential, RequestId};
use std::time::Duration;

const N: usize = 20;

/// Poll a synchronous condition instead of guessing a sleep duration. Same
/// shape as `outage.rs`'s helper of the same name.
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

/// §17.11: the plan's stated concurrency target. Twenty simultaneous
/// `/v1/messages` streams must each complete, each must open exactly one
/// upstream Anthropic request, and -- the part a naive "did it complete"
/// check would miss entirely -- each must receive only the content actually
/// addressed to it.
///
/// Indices are arrival-order (see `harness/mod.rs`'s `emit_to` doc comment),
/// so each launch is synchronized against `call_count()` before the next one
/// fires, giving a deterministic index -> response mapping instead of racing
/// twenty uncoordinated launches against an unordered stub registration.
///
/// Regression this catches: any bug that routes a chunk to the wrong
/// request under concurrent load -- e.g. `Router::emit` falling back to a
/// process-wide broadcast instead of a per-request channel, or an off-by-one
/// in the stub's `emit_to` indexing -- would leak stream A's content into
/// stream B's response. Checking only "20 streams completed with a
/// `message_stop`" (the original task-sketch shape) would pass unchanged
/// through that bug, since every stream would still see *some*
/// `message_stop`; this test instead fails the "does not contain any other
/// stream's marker" assertion.
#[tokio::test]
async fn twenty_concurrent_streams_each_receive_only_their_own_content() {
    let h = Harness::start().await;
    let client = reqwest::Client::new();

    let mut responses = Vec::with_capacity(N);
    for i in 0..N {
        let resp = client
            .post(format!("{}/v1/messages", h.gateway_url))
            .header("authorization", "Bearer test-token")
            .body(r#"{"model":"claude-opus-5","stream":true}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        responses.push(resp);

        assert!(
            poll_until(Duration::from_secs(3), || h.anthropic.call_count() == i + 1).await,
            "upstream request {i} never opened; stub has seen {} calls total",
            h.anthropic.call_count()
        );
    }
    assert_eq!(h.anthropic.call_count(), N, "one upstream request per local request");

    for i in 0..N {
        h.anthropic.emit_to(
            i,
            &format!(
                "event: content_block_delta\n\
                 data: {{\"type\":\"content_block_delta\",\"marker\":\"only-stream-{i}\"}}\n\n"
            ),
        );
        h.anthropic.emit_to(i, "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n");
        h.anthropic.finish_one(i);
    }

    let mut readers = Vec::with_capacity(N);
    for (i, resp) in responses.into_iter().enumerate() {
        readers.push(tokio::spawn(async move {
            let mut resp = resp;
            let mut body = String::new();
            let _ = tokio::time::timeout(Duration::from_secs(5), async {
                while let Ok(Some(c)) = resp.chunk().await {
                    body.push_str(&String::from_utf8_lossy(&c));
                }
            })
            .await;
            (i, body)
        }));
    }

    let mut bodies = vec![String::new(); N];
    for r in readers {
        let (i, body) = r.await.unwrap();
        bodies[i] = body;
    }

    // Markers are matched with the closing JSON quote so e.g. "only-stream-1"
    // cannot accidentally match inside "only-stream-10".
    let marker = |i: usize| format!("\"only-stream-{i}\"");

    for (i, body) in bodies.iter().enumerate() {
        assert!(
            body.contains(&marker(i)),
            "stream {i} never received its own content; got: {body}"
        );
        assert!(body.contains("message_stop"), "stream {i} never completed; got: {body}");
        for j in 0..N {
            if i != j {
                assert!(
                    !body.contains(&marker(j)),
                    "stream {i} received stream {j}'s content -- routing crossed streams. \
                     got: {body}"
                );
            }
        }
    }
}

/// §17.12: a request whose local reader never drains its queue must not
/// starve the other nineteen, and its replay cursor must never advance past
/// what it actually received.
///
/// Drives `gateway::inbound::spawn` -- the real production frame-processing
/// loop -- directly over an in-process channel, rather than going through a
/// full HTTP/WebSocket stack. That is deliberate, not a shortcut: making a
/// real HTTP client "not read" reliably produce backpressure all the way
/// back to `Router::emit` would require exhausting the OS socket buffers and
/// hyper's own internal buffering, sizes this test does not control and
/// cannot pin down without becoming a flaky, machine-dependent test (exactly
/// the kind of thing this project has already burned time chasing). Talking
/// to `inbound::spawn` directly gets the actual coupling under test --
/// `if streams.emit(..) { streams.set_last_emitted(..) }` -- with fully
/// deterministic, in-process channel semantics instead.
///
/// Regression this catches: `inbound.rs`'s `ServerEvent` handler switching
/// from `Router::emit`'s non-blocking `try_send` to a blocking `send().await`
/// (e.g. during a refactor toward "never drop an event") would make the
/// single shared frame-processing task hang forever on the blocked stream's
/// full queue, and every one of the nineteen healthy receives below would
/// time out. Unconditionally calling `set_last_emitted` regardless of
/// whether `emit` succeeded would make the final assertion fail (the cursor
/// would read 500, not 2), silently promising the client delivery that never
/// happened -- precisely the "silent, unrecoverable content gap" class of
/// bug this project has already hit three times in the reconnect path.
#[tokio::test]
async fn a_blocked_readers_full_queue_does_not_stall_frame_processing_for_nineteen_others() {
    use moshllm::auth::device::DeviceKey;
    use moshllm::config::Config;
    use moshllm::gateway::inbound;
    use moshllm::gateway::journal::Journal;
    use moshllm::gateway::link::LinkHandle;
    use moshllm_proto::{Frame, ServerEvent};
    use std::sync::Arc;
    use tokio::sync::{mpsc, watch};

    let dir = std::env::temp_dir().join(format!(
        "moshllm-concurrency-inbound-{}",
        moshllm::auth::verify::new_nonce().replace(['-', '_'], "")
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let journal = Arc::new(Journal::open(&dir.join("gateway.db")).await.unwrap());
    let streams = Router::new();

    // This link can never connect (port 1 refuses immediately on loopback).
    // That's irrelevant here: the frame-processing loop under test consumes
    // `ServerEvent`s from `inbound_rx` and never touches `link` itself (only
    // the separate "flush on reconnect" task does, which this test never
    // triggers). A valid `LinkHandle` is only needed to satisfy the
    // signature.
    let cfg = Config { relay_url: "ws://127.0.0.1:1/link".into(), ..Config::default() };
    let key = Arc::new(DeviceKey::load_or_create(&dir.join("device.ed25519")).unwrap());
    let (link_inbound_tx, _link_inbound_rx) = mpsc::channel(8);
    let (connected_tx, connected_rx) = watch::channel(false);
    let link = LinkHandle::spawn(cfg.clone(), key, link_inbound_tx, connected_tx);

    let blocked_id = RequestId::from_string("req_blocked".into());
    // Capacity 2: small enough to overrun deterministically in a handful of
    // sends, matching the brief's "fills and then refuses" shape.
    let _blocked_rx = streams.register(blocked_id.clone(), None, 2);

    let mut healthy = Vec::with_capacity(N - 1);
    for i in 0..(N - 1) {
        let id = RequestId::from_string(format!("req_{i}"));
        let rx = streams.register(id.clone(), None, 64);
        healthy.push((id, rx));
    }

    let (frame_tx, frame_rx) = mpsc::channel::<Frame>(4096);
    inbound::spawn(cfg, journal.clone(), streams.clone(), link, frame_rx, connected_rx);

    // Overrun the blocked stream hard: 500 events against a queue of 2.
    // Nobody ever drains `_blocked_rx`, so only the first two can possibly
    // be delivered; the rest must be dropped without blocking the loop.
    for n in 1..=500u64 {
        frame_tx
            .send(Frame::ServerEvent(ServerEvent {
                request_id: blocked_id.clone(),
                server_seq: n,
                event_name: "content_block_delta".into(),
                event_data: serde_json::json!({"n": n}),
            }))
            .await
            .unwrap();
    }

    // Every healthy stream gets exactly one event, enqueued strictly after
    // all 500 blocked-stream events on the same single-consumer channel.
    for (id, _) in &healthy {
        frame_tx
            .send(Frame::ServerEvent(ServerEvent {
                request_id: id.clone(),
                server_seq: 1,
                event_name: "content_block_delta".into(),
                event_data: serde_json::json!({"ok": true}),
            }))
            .await
            .unwrap();
    }

    // Because `inbound::spawn`'s frame loop is a single FIFO consumer over
    // one channel, and every healthy event was enqueued strictly after all
    // 500 blocked-stream events, successfully receiving all nineteen here
    // is itself the proof that the blocked stream's full queue never
    // stalled the shared loop -- no extra sleep needed to "let it settle".
    for (id, rx) in &mut healthy {
        let got = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap_or_else(|_| panic!("{id} starved by the blocked stream's full queue"))
            .unwrap_or_else(|| panic!("{id} channel closed unexpectedly"));
        assert!(got.contains("\"ok\":true"), "wrong content delivered to {id}: {got}");
    }

    // The blocked stream's cursor must sit exactly where delivery actually
    // stopped -- its queue capacity -- never claiming credit for chunks that
    // were silently dropped.
    assert_eq!(
        streams.last_emitted(&blocked_id),
        Some(2),
        "cursor advanced past what the blocked stream actually received"
    );
}

/// Concurrent requests must not share credential state. `Router`'s existing
/// unit test (`credential_is_retrievable_while_registered_and_gone_after`)
/// only ever has one request registered at a time, so it cannot see a bug
/// where credentials leak across requests -- e.g. a single shared slot
/// instead of a per-`RequestId` map, which under real §17.11-scale
/// concurrency would mean request A's credential gets forwarded to
/// Anthropic on behalf of request B.
///
/// Regression this catches: `Router`'s credential storage collapsing to
/// anything less than one slot per registered `RequestId` (a single
/// `Option<Credential>` field, or a map keyed by something coarser than the
/// request id) would make one of the two assertions below read the other
/// request's token or scheme.
#[tokio::test]
async fn concurrently_registered_requests_keep_independent_credentials() {
    let r = Router::new();
    let a = RequestId::from_string("req_a".into());
    let b = RequestId::from_string("req_b".into());
    let _ra = r.register(a.clone(), Some(Credential::new("Bearer".into(), "tok-a".into())), 8);
    let _rb = r.register(b.clone(), Some(Credential::new("x-api-key".into(), "tok-b".into())), 8);

    assert_eq!(r.credential(&a).unwrap().expose(), "tok-a");
    assert_eq!(r.credential(&a).unwrap().scheme(), "Bearer");
    assert_eq!(r.credential(&b).unwrap().expose(), "tok-b");
    assert_eq!(r.credential(&b).unwrap().scheme(), "x-api-key");
}

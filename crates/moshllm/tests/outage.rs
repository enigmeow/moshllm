//! Acceptance tests per Task 17: passthrough, the train tunnel, and ordered
//! replay/no-duplicate-spend guards. See `.superpowers/sdd/.../task-17-brief.md`.
//!
//! `basic_passthrough_...` and `a_request_accepted_during_an_outage_...` are
//! straightforward; each proves exactly one thing and is cheap to keep. The
//! other two carry real weight and are documented inline:
//!
//! - `train_tunnel_outage_then_reconnect_replays_events_in_order_and_completes`
//!   is the project's reason for existing: an active stream survives a real
//!   gateway<->relay outage and, on reconnect, receives the events the relay
//!   buffered while the link was down, in order, followed by a normal
//!   completion. This deliberately drives the full stack (HTTP -> gateway ->
//!   tunnel -> relay -> stub Anthropic) rather than asserting against
//!   `EventLog` directly, because "replay reaches the client in order" is a
//!   transport-and-scheduling property that a storage-layer test cannot see
//!   (`eventlog.rs` already covers ordering at the storage layer in its own
//!   unit tests, so duplicating that here would be dead weight, not
//!   coverage). It used to be `#[ignore]`d: it found a genuine product bug
//!   (post-reconnect live events were recorded but never delivered) rather
//!   than a test bug — see its own doc comment, `task-17-report.md`, and
//!   `fix-post-reconnect-delivery-report.md` for the full diagnosis and fix.
//! - `no_duplicate_upstream_request_when_start_request_is_retried` asserts
//!   against `CreateOutcome` directly, not a call count, so it cannot pass
//!   by accident (see its own doc comment below).
mod harness;

use harness::Harness;
use std::time::Duration;

fn delta(i: usize) -> String {
    format!(
        "event: content_block_delta\ndata: {{\"type\":\"content_block_delta\",\"index\":{i}}}\n\n"
    )
}

/// Read SSE chunks from a streaming response until it ends or the deadline
/// hits, returning whatever was read so far either way.
///
/// Built on `spawn_reader`/`read_until` (the same incremental-read machinery
/// the train-tunnel test uses) rather than looping over `resp.chunk()`
/// directly inside a `tokio::time::timeout` future: a plain `timeout(...,
/// fut)` drops `fut` on expiry along with any local state it owns, so a
/// `String` accumulated *inside* that future is lost the instant the
/// deadline fires -- exactly the outage case, where the SSE stream never
/// ends and the timeout always fires. Accumulating into a buffer that lives
/// outside the timed future (via `read_until`, whose own loop only times out
/// the *wait for the next chunk*, not the accumulation) means a timeout
/// yields the pings/content read so far instead of an empty string.
async fn collect(resp: reqwest::Response, deadline: Duration) -> String {
    let mut rx = spawn_reader(resp);
    let mut out = String::new();
    // Never-true predicate: always run until the stream ends or the deadline
    // elapses, exactly like the old loop's `while let Ok(Some(chunk))`.
    read_until(&mut rx, &mut out, |_| false, deadline).await;
    out
}

/// Pump a streaming response's chunks onto a channel in the background, so a
/// test can interleave *reading* with harness actions (`drop_link`,
/// `restore_link`, `emit_to`) instead of blocking until the whole response
/// ends. Only the train-tunnel test needs this: it must inspect the body at
/// several points while the stream is still open.
fn spawn_reader(resp: reqwest::Response) -> tokio::sync::mpsc::UnboundedReceiver<String> {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut resp = resp;
        while let Ok(Some(chunk)) = resp.chunk().await {
            if tx.send(String::from_utf8_lossy(&chunk).into_owned()).is_err() {
                break;
            }
        }
    });
    rx
}

/// Drain `rx` into `buf` until `predicate(buf)` holds or `deadline` elapses,
/// then report which. This is the real-signal alternative to a fixed
/// `sleep`: each iteration blocks only on the next chunk actually arriving
/// (or the deadline), rather than guessing how long something should take.
async fn read_until(
    rx: &mut tokio::sync::mpsc::UnboundedReceiver<String>,
    buf: &mut String,
    predicate: impl Fn(&str) -> bool,
    deadline: Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + deadline;
    loop {
        if predicate(buf) {
            return true;
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return predicate(buf);
        }
        match tokio::time::timeout(remaining, rx.recv()).await {
            Ok(Some(chunk)) => buf.push_str(&chunk),
            Ok(None) => return predicate(buf), // stream ended
            Err(_) => return predicate(buf),   // deadline hit waiting for the next chunk
        }
    }
}

/// Poll a synchronous condition (`call_count()`, `link_connected()`, ...)
/// instead of guessing a sleep duration. Same 10ms granularity as the
/// harness's own `wait_for_link`.
async fn poll_until(deadline: Duration, mut cond: impl FnMut() -> bool) -> bool {
    let deadline = tokio::time::Instant::now() + deadline;
    loop {
        if cond() {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return cond();
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// §17.1: a normal, uninterrupted request streams straight through.
///
/// Regression this catches: any change that breaks plain passthrough
/// (e.g. the ping-injection wrapper introduced in Task 12 swallowing or
/// reordering real upstream chunks, or forwarding stopping working at all).
/// Without this test, a passthrough regression would only surface as later,
/// harder-to-diagnose failures in the outage/replay tests.
#[tokio::test]
async fn basic_passthrough_streams_upstream_events_to_the_client() {
    let h = Harness::start().await;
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
    assert_eq!(resp.headers()["content-type"], "text/event-stream");

    tokio::time::sleep(Duration::from_millis(200)).await;
    h.anthropic.emit(&delta(0));
    h.anthropic.emit("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n");
    h.anthropic.finish();

    let body = collect(resp, Duration::from_secs(5)).await;
    assert!(body.contains("content_block_delta"), "got: {body}");
    assert!(body.contains("message_stop"), "got: {body}");
    assert_eq!(h.anthropic.call_count(), 1);
}

/// Design §4.1: a request that arrives while the link is already down must
/// still get a 200 and real keepalive pings, never a rejection and never
/// fabricated content.
///
/// Regression this catches: a "fail fast if the relay is unreachable"
/// implementation (the tempting-but-wrong alternative to §4.1) would return
/// a non-200 here; a ping mechanism that silently no-ops when the link is
/// down would produce a body with no `event: ping` at all; and a broken
/// keepalive that improvises content instead of a real ping would leak a
/// `text_delta` into the stream while nothing has actually happened yet.
#[tokio::test]
async fn a_request_accepted_during_an_outage_gets_200_and_pings() {
    let mut h = Harness::start().await;
    h.drop_link();
    tokio::time::sleep(Duration::from_millis(400)).await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("{}/v1/messages", h.gateway_url))
        .header("authorization", "Bearer test-token")
        .body(r#"{"model":"claude-opus-5","stream":true}"#)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200, "must accept, not reject, while the link is down");

    // The ping cadence in the harness is 200ms; a second of reading must show them.
    let body = collect(resp, Duration::from_secs(1)).await;
    assert!(body.contains("event: ping"), "expected keepalive pings, got: {body}");
    assert!(
        !body.contains("text_delta"),
        "must never fabricate content during an outage: {body}"
    );
}

/// §17.2, the train tunnel — the project's entire reason for existing: an
/// already-active stream survives a real gateway<->relay outage and, on
/// reconnect, the client receives the events that piled up in the relay's
/// eventlog while the link was down, in order, followed by a normal
/// completion — with no second upstream (billed) request anywhere in the
/// cycle.
///
/// Every assertion is prefixed with the stage it guards, so a failure names
/// *where* the pipeline broke instead of just "assertion failed":
///   [accepted]           the initial POST gets a 200
///   [active stream]      pre-outage content reaches the client normally,
///                        proving this is a live stream, not a fresh
///                        request created after the outage (that path is
///                        covered separately, above)
///   [outage]             the tunnel is genuinely down (`link_connected()`
///                        goes false) — see harness/mod.rs's `Tunnel` doc
///                        comment for why this can't be faked by merely
///                        aborting the relay's own accept loop
///   [pings emitted]      the client sees real keepalive pings, not
///                        silence, and never a fabricated text_delta,
///                        while the link is down
///   [withheld]           events recorded during the outage do NOT leak to
///                        the client before reconnect — the sharpest way to
///                        tell genuine replay-on-reconnect apart from
///                        events merely being forwarded live
///   [reconnect happened] `restore_link` succeeds (it panics with a clear
///                        message via LINK_RESTORE_TIMEOUT if it doesn't)
///                        and `link_connected()` flips back to true
///   [replay ordered]     the withheld events arrive, in order, exactly once
///   [completion]         message_stop arrives, the stream ends cleanly,
///                        and the whole outage-and-reconnect cycle never
///                        opened a second upstream request
///
/// Regression this catches, concretely:
/// - If pings were not emitted during the outage (e.g. `ping_wrapped`'s
///   `!link.is_connected()` check were inverted or dropped), the [pings
///   emitted] assertion fails with the accumulated body showing zero
///   `event: ping` occurrences — see the dedicated proof below that this
///   assertion really does fail without them.
/// - If replay were unordered (e.g. `events_after` lost its `ORDER BY
///   server_seq ASC`, or `inbound.rs`'s dedup used the events in whatever
///   order they arrived instead of published order), the [replay ordered]
///   assertion fails because `index 1` would appear after `index 2` in the
///   body. See the dedicated proof below.
/// - If reconnect resent the request from scratch instead of resuming
///   (`inbound.rs` sending `StartRequest` instead of `ResumeRequest`
///   because it forgot the request was already `sent_upstream`), the
///   [completion] call-count assertion fails at 2, and — because the stub
///   only ever had `emit_to(0, ...)` primed — the [replay ordered]
///   assertion would also very likely fail first, since a second upstream
///   call opens a *second* stub connection at index 1, not index 0.
///
/// FIXED — was `#[ignore]`d with a confirmed product bug diagnosis (see
/// `task-17-report.md` and `fix-post-reconnect-delivery-report.md` for the
/// full history). Every stage up through [replay ordered] always passed;
/// [completion] used to time out waiting for `message_stop` because
/// `relay::registry::run_frame_loop` created its `out_tx`/`out_rx` pair
/// fresh per WebSocket connection and cloned `out_tx` into each
/// `upstream::run` task spawned under that connection. When the link
/// dropped, that `run_frame_loop` returned and dropped `out_rx`, permanently
/// closing the channel; the still-running `upstream::run` task (deliberately
/// kept alive — holding the real Anthropic stream open through the outage is
/// the entire point) kept appending events to the eventlog but every
/// `out.send(...)` failed, so it silently stopped forwarding. On reconnect,
/// a brand-new `run_frame_loop` got a brand-new `out_tx`/`out_rx`; nothing
/// reattached the pre-outage task's forwarding to it, so any event
/// generated after the reconnect (here, `message_stop`) was persisted but
/// never delivered, and `gateway::inbound` only issues `ResumeRequest` once
/// per reconnect, so nothing asked for it again.
///
/// The fix hoists the `out_tx`/`out_rx` channel onto `RelayState` (created
/// once in `serve_on`, shared for the process's lifetime) instead of
/// per-connection, so an upstream task's `Sender` is always wired to a live
/// `Receiver` regardless of how many times the gateway reconnects. Because
/// `mpsc::Receiver` is single-consumer, the receiving half is
/// `Arc<Mutex<Receiver<Frame>>>`; each connection's `run_frame_loop` locks it
/// once, for its own lifetime, and drains it as one more arm of the same
/// `select!` loop that already handles inbound frames (including
/// `ResumeRequest`'s replay) -- deliberately NOT a separately spawned task,
/// which would let live forwarding and replay call the write side
/// concurrently and reorder events for the same `request_id`. See
/// `registry::run_frame_loop`'s doc comment for the full argument.
#[tokio::test]
async fn train_tunnel_outage_then_reconnect_replays_events_in_order_and_completes() {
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
    assert_eq!(resp.status(), 200, "stage [accepted]: initial request must be accepted");
    let mut rx = spawn_reader(resp);
    let mut body = String::new();

    assert!(
        poll_until(Duration::from_secs(3), || h.anthropic.call_count() == 1).await,
        "stage [active stream]: upstream request never opened"
    );
    h.anthropic.emit_to(0, &delta(0));
    assert!(
        read_until(&mut rx, &mut body, |b| b.contains("\"index\":0"), Duration::from_secs(3))
            .await,
        "stage [active stream]: pre-outage content never reached the client; got: {body}"
    );

    h.drop_link();
    assert!(
        poll_until(Duration::from_secs(3), || !h.link_connected()).await,
        "stage [outage]: gateway<->relay link never actually went down"
    );

    // The relay's connection to Anthropic is untouched by severing the
    // gateway<->relay tunnel -- holding this open through a client-side
    // outage is the entire design. These two events get recorded in the
    // relay's eventlog but must not reach the gateway while the link is down.
    h.anthropic.emit_to(0, &delta(1));
    h.anthropic.emit_to(0, &delta(2));

    assert!(
        read_until(
            &mut rx,
            &mut body,
            |b| b.matches("event: ping").count() >= 3,
            Duration::from_secs(3),
        )
        .await,
        "stage [pings emitted]: fewer than 3 keepalive pings arrived during the outage \
         (ping cadence is 200ms); got: {body}"
    );
    assert!(
        !body.contains("text_delta"),
        "stage [pings emitted]: must never fabricate content during an outage; got: {body}"
    );
    assert!(
        !body.contains("\"index\":1") && !body.contains("\"index\":2"),
        "stage [withheld]: events recorded during the outage leaked to the client before \
         reconnect -- nothing is actually being withheld/replayed; got: {body}"
    );

    h.restore_link().await; // panics via LINK_RESTORE_TIMEOUT if reconnect never happens
    assert!(h.link_connected(), "stage [reconnect happened]: link_connected() must be true");

    assert!(
        read_until(&mut rx, &mut body, |b| b.contains("\"index\":2"), Duration::from_secs(5))
            .await,
        "stage [replay ordered]: events withheld during the outage never reached the client \
         after reconnect; got: {body}"
    );
    let pos0 = body.find("\"index\":0").expect("stage [replay ordered]: index 0 missing");
    let pos1 = body.find("\"index\":1").expect("stage [replay ordered]: index 1 missing");
    let pos2 = body.find("\"index\":2").expect("stage [replay ordered]: index 2 missing");
    assert!(
        pos0 < pos1 && pos1 < pos2,
        "stage [replay ordered]: replayed events arrived out of order; got: {body}"
    );
    assert_eq!(
        body.matches("\"index\":1").count(),
        1,
        "stage [replay ordered]: an event was replayed more than once; got: {body}"
    );
    assert_eq!(
        body.matches("\"index\":2").count(),
        1,
        "stage [replay ordered]: an event was replayed more than once; got: {body}"
    );

    h.anthropic.emit_to(0, "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n");
    h.anthropic.finish_one(0);
    assert!(
        read_until(&mut rx, &mut body, |b| b.contains("message_stop"), Duration::from_secs(5))
            .await,
        "stage [completion]: response never completed; got: {body}"
    );
    assert_eq!(
        h.anthropic.call_count(),
        1,
        "stage [completion]: the outage-and-reconnect cycle must not have opened a second \
         upstream request -- that is real money"
    );
}

/// A narrower, deterministic sibling of the train-tunnel test above: instead
/// of the live event arriving *after* reconnect (racy to force from outside
/// the relay), here the whole response -- content and `message_stop` --
/// completes entirely *during* the outage, with nobody connected to receive
/// any of it. This specifically exercises `registry::run_frame_loop`'s
/// terminal-frame self-healing: `ResumeRequest`'s replay checks whether the
/// request already reached a terminal state and resends a `RequestComplete`
/// on its own if so, rather than depending solely on the original live
/// `RequestComplete` frame -- which, unlike a `ServerEvent`, has no other
/// replay of its own if it's ever lost in the handoff between connections
/// (see `run_frame_loop`'s and `EventLog::terminal_status`'s doc comments).
///
/// Asserting only `body.contains("message_stop")` (as the train-tunnel test
/// does for its own [completion] stage) would not catch a regression here:
/// the content can arrive queued through `out_rx` even if `RequestComplete`
/// specifically never does, leaving the client's SSE stream open forever
/// with all the right text already in it. So this test additionally drains
/// the reader to confirm the stream actually *closes* -- proof that
/// `Frame::RequestComplete` reached the gateway and `streams.unregister` ran,
/// not just that the event bytes did.
#[tokio::test]
async fn a_request_that_completes_entirely_during_an_outage_still_closes_the_stream_on_reconnect()
{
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
    let mut rx = spawn_reader(resp);
    let mut body = String::new();

    assert!(
        poll_until(Duration::from_secs(3), || h.anthropic.call_count() == 1).await,
        "upstream request never opened"
    );

    h.drop_link();
    assert!(
        poll_until(Duration::from_secs(3), || !h.link_connected()).await,
        "gateway<->relay link never actually went down"
    );

    // The entire response -- content, message_stop, and the upstream
    // connection closing -- happens while nobody is attached to receive any
    // of it. `upstream::run` keeps recording to the log throughout (that is
    // the whole point), including the final `RequestComplete`.
    h.anthropic.emit_to(0, &delta(0));
    h.anthropic.emit_to(0, "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n");
    h.anthropic.finish_one(0);

    h.restore_link().await;
    assert!(h.link_connected());

    assert!(
        read_until(&mut rx, &mut body, |b| b.contains("message_stop"), Duration::from_secs(5))
            .await,
        "message_stop, generated entirely during the outage, was never delivered after \
         reconnect; got: {body}"
    );

    // The stream must actually end, not just deliver the SSE text and then
    // hang forever waiting for a close that never comes.
    let closed = tokio::time::timeout(Duration::from_secs(5), async {
        while rx.recv().await.is_some() {}
    })
    .await
    .is_ok();
    assert!(
        closed,
        "the client's HTTP stream never closed after the request completed -- \
         RequestComplete likely never reached the gateway, so the reader is stuck \
         waiting for a close that will never arrive"
    );

    assert_eq!(
        h.anthropic.call_count(),
        1,
        "the outage-and-reconnect cycle must not have opened a second upstream request"
    );
}

/// §17.4 / real-money guard: a gateway retry of `start_request` (the frame
/// the relay receives, not the client-facing HTTP retry) must not open a
/// second Anthropic request.
///
/// Deliberately asserts against `CreateOutcome` rather than a call count:
/// a call-count assertion could pass for a test that never actually
/// triggered a retry at all (a vacuously true "still 1 call" if the second
/// `create_request` were, say, accidentally skipped). Asserting
/// `CreateOutcome::AlreadyExists` cannot pass by accident — it requires the
/// second call to genuinely hit the same-id/same-hash retry path.
///
/// Regression this catches: `create_request`'s existing-row branch (see
/// `eventlog.rs`) being changed to always return `Created` (or a caller
/// site opening the upstream connection before checking the outcome) would
/// make a gateway resend of `start_request` — e.g. after a reconnect that
/// mis-tracks `sent_upstream` — pay for a second live Anthropic stream.
#[tokio::test]
async fn no_duplicate_upstream_request_when_start_request_is_retried() {
    use moshllm::relay::eventlog::{CreateOutcome, EventLog};
    use moshllm_proto::RequestId;

    let log = EventLog::open_memory().await.unwrap();
    let id = RequestId::from_string("req_1".into());

    let first = log.create_request(&id, "sha256:same", &vec![], "{}", "c").await.unwrap();
    assert_eq!(first, CreateOutcome::Created, "first call opens upstream");

    let retry = log.create_request(&id, "sha256:same", &vec![], "{}", "c").await.unwrap();
    assert!(
        matches!(retry, CreateOutcome::AlreadyExists { .. }),
        "a retry must NOT open a second Anthropic request — that is real money"
    );

    let conflict = log.create_request(&id, "sha256:other", &vec![], "{}", "c").await.unwrap();
    assert!(matches!(conflict, CreateOutcome::Conflict { .. }));
}

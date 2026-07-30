// Small, permanent proof that `tests/harness/mod.rs` actually compiles and
// works, rather than sitting inert until Task 17 first adds `mod harness;`.
// Cargo only auto-targets files directly under `tests/` (not files in
// subdirectories), so without a consumer like this one, `harness/mod.rs`
// would carry zero automated verification and any rot in it would only be
// discovered at the start of Task 17.
//
// This is a smoke test, not an acceptance test -- it exists to prove the
// harness links up and its two link-toggling primitives (`drop_link`,
// `restore_link`) work, not to cover the outage/replay/concurrency
// properties themselves. Those belong in Tasks 17 and 18.
mod harness;

use harness::Harness;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[tokio::test]
async fn harness_links_up_and_streams_a_full_round_trip() {
    let h = Harness::start().await;
    assert_eq!(h.anthropic.call_count(), 0, "no request issued yet");

    let addr = h.gateway_url.trim_start_matches("http://").to_string();
    let mut stream = TcpStream::connect(&addr).await.unwrap();
    let body = "{}";
    let req = format!(
        "POST /v1/messages HTTP/1.1\r\nHost: {addr}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).await.unwrap();

    // Give the request time to reach the relay and open the stub.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(h.anthropic.call_count(), 1, "stub anthropic should see exactly one open");

    h.anthropic.emit("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n");
    h.anthropic.finish();

    let mut buf = Vec::new();
    tokio::time::timeout(Duration::from_secs(3), stream.read_to_end(&mut buf))
        .await
        .expect("gateway never closed the stream")
        .unwrap();
    let text = String::from_utf8_lossy(&buf);
    assert!(text.contains("200 OK"), "got: {text}");
    assert!(text.contains("message_stop"), "got: {text}");

    let relay_text = h.relay_log.dump_all_text().await.unwrap();
    assert!(relay_text.contains("message_stop"), "relay eventlog should contain the event");
}

#[tokio::test]
async fn drop_link_then_restore_link_actually_cycles_the_connection() {
    let mut h = Harness::start().await;
    assert!(h.link_connected(), "should be connected right after start");

    h.drop_link();
    let disconnected = tokio::time::timeout(Duration::from_secs(3), async {
        while h.link_connected() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(disconnected.is_ok(), "drop_link must sever the live gateway<->relay session");

    // A request accepted while the link is down must still get 200 and
    // pings, not a rejection -- see design §4.1. This also proves the
    // gateway genuinely believes the link is down, not just that our own
    // `link_connected()` probe says so.
    let addr = h.gateway_url.trim_start_matches("http://").to_string();
    let mut stream = TcpStream::connect(&addr).await.unwrap();
    let body = "{}";
    let req = format!(
        "POST /v1/messages HTTP/1.1\r\nHost: {addr}\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut head = [0u8; 512];
    let n = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut head))
        .await
        .expect("gateway never responded")
        .unwrap();
    let head = String::from_utf8_lossy(&head[..n]);
    assert!(head.contains("200 OK"), "must accept, not reject, while the link is down: {head}");
    drop(stream);

    h.restore_link().await; // panics via LINK_RESTORE_TIMEOUT if this fails
    assert!(h.link_connected(), "restore_link must leave the link connected");

    // The link being back must be a *usable* link, not just a flag: a fresh
    // request should reach the (still-running) stub Anthropic. Read only
    // the response head, not the full body -- this request is never
    // finished (no `emit`/`finish`), so waiting for the stream to close
    // would hang until the test's own timeout.
    let calls_before = h.anthropic.call_count();
    let mut stream2 = TcpStream::connect(&addr).await.unwrap();
    let req2 = format!(
        "POST /v1/messages HTTP/1.1\r\nHost: {addr}\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream2.write_all(req2.as_bytes()).await.unwrap();
    let mut head2 = [0u8; 512];
    let n2 = tokio::time::timeout(Duration::from_secs(2), stream2.read(&mut head2))
        .await
        .expect("gateway never responded to the post-restore request")
        .unwrap();
    assert!(String::from_utf8_lossy(&head2[..n2]).contains("200 OK"));

    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        h.anthropic.call_count() > calls_before,
        "a request after restore_link must reach the stub"
    );
}

//! C1 (final review): a gateway connection whose peer vanishes with no FIN
//! and no RST wedges `relay::registry::run_frame_loop` on `stream.next()`
//! forever, which -- pre-fix -- held `RelayState::out_rx`'s lock forever
//! too, so a genuine reconnect attempt could never attach and every open
//! stream went silent while the gateway believed it was connected. See
//! `RelayState::current_conn`'s doc comment and `run_frame_loop`'s own doc
//! comment for the fix (unconditional eviction of the predecessor
//! connection, plus a bounded lock as a backstop).
//!
//! This drives the real relay over a real TCP/WebSocket connection -- no
//! gateway, no harness tunnel -- with a hand-rolled client that performs the
//! actual moshllm handshake and then, for connection A, simply stops: no
//! more reads, no more writes, no close. That leaves a genuinely open TCP
//! connection the relay's own `stream.next()` will never see anything more
//! from, which is functionally the same failure mode as the product's named
//! scenario (a laptop's lid closing on Wi-Fi) from the relay's point of
//! view -- its read side never resolves either way.

use futures_util::{SinkExt, StreamExt};
use moshllm::auth::device::DeviceKey;
use moshllm::relay::devices::DeviceRegistry;
use moshllm::relay::eventlog::EventLog;
use moshllm::relay::ws;
use moshllm_proto::{AuthResponse, Frame, Hello, PingPong};
use std::sync::Arc;
use std::time::Duration;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::MaybeTlsStream;

type WsStream = tokio_tungstenite::WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

const PROTOCOL_VERSION: u32 = 1;

fn unique_dir(tag: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "moshllm-wedge-{tag}-{}",
        moshllm::auth::verify::new_nonce().replace(['-', '_'], "")
    ));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Start a bare relay (no gateway) on a real loopback port and return its
/// `ws://.../link` URL.
async fn start_relay() -> (String, Arc<EventLog>, DeviceKey) {
    let dir = unique_dir("relay");
    let log = Arc::new(EventLog::open(&dir.join("relay.db")).await.unwrap());
    let key = DeviceKey::load_or_create(&dir.join("device.ed25519")).unwrap();
    let devices = Arc::new(DeviceRegistry::from_keys([key.public_key_b64()]));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let cfg = moshllm::config::Config::default();
    {
        let log = log.clone();
        tokio::spawn(async move {
            ws::serve_on(listener, cfg, log, devices).await.unwrap();
        });
    }
    (format!("ws://{addr}/link"), log, key)
}

/// Connect and run the real moshllm auth handshake by hand -- the same four
/// frames `gateway::link::connect_once` exchanges -- returning the connected
/// stream right after `hello_ack` arrives, without yet touching it further.
async fn connect_and_authenticate(url: &str, key: &DeviceKey) -> WsStream {
    let (mut ws, _) = tokio_tungstenite::connect_async(url).await.unwrap();

    let client_id = key.client_id();
    ws.send(Message::Text(
        serde_json::to_string(&Frame::Hello(Hello {
            protocol_version: PROTOCOL_VERSION,
            client_id: client_id.clone(),
            auth_kind: "ed25519-challenge".into(),
        }))
        .unwrap(),
    ))
    .await
    .unwrap();

    let challenge = loop {
        match ws.next().await.unwrap().unwrap() {
            Message::Text(t) => match serde_json::from_str::<Frame>(&t).unwrap() {
                Frame::AuthChallenge(c) => break c,
                other => panic!("expected auth_challenge, got {other:?}"),
            },
            _ => continue,
        }
    };

    let timestamp = ws::now_rfc3339();
    let signature = key.sign_challenge(&challenge.nonce, &timestamp, &client_id, PROTOCOL_VERSION);
    ws.send(Message::Text(
        serde_json::to_string(&Frame::AuthResponse(AuthResponse {
            client_id: client_id.clone(),
            timestamp,
            signature_alg: "ed25519".into(),
            signature,
        }))
        .unwrap(),
    ))
    .await
    .unwrap();

    loop {
        match ws.next().await.unwrap().unwrap() {
            Message::Text(t) => match serde_json::from_str::<Frame>(&t).unwrap() {
                Frame::HelloAck(_) => break,
                other => panic!("expected hello_ack, got {other:?}"),
            },
            _ => continue,
        }
    }

    ws
}

/// A wedged predecessor -- authenticated, holding `out_rx`'s lock, then
/// silent forever -- must not prevent a fresh connection from authenticating
/// and being served. This is the money assertion for C1: without eviction,
/// connection B would hang on the very same `out_rx_arc.lock()` connection A
/// is sitting on top of, and this test would time out waiting for B's
/// `hello_ack` -- nothing here depends on `LINK_IDLE_TIMEOUT` ever firing.
#[tokio::test]
async fn a_wedged_connection_does_not_prevent_a_new_one_from_being_served() {
    let (url, _log, key) = start_relay().await;

    // Connection A: authenticate, then go silent forever -- no more reads,
    // no more writes, no close. `run_frame_loop` is left parked on
    // `stream.next()` exactly as it would be behind a real half-open socket.
    let conn_a = connect_and_authenticate(&url, &key).await;

    // Connection B: a second, genuine reconnect attempt (same device,
    // same relay) while A is still sitting there wedged. Must authenticate
    // and receive `hello_ack` well within `LINK_IDLE_TIMEOUT` (35s) -- a
    // bound tight enough that success can only be explained by eviction,
    // not by A's own idle timeout eventually giving up on its own.
    let connect_b = connect_and_authenticate(&url, &key);
    let mut conn_b = tokio::time::timeout(Duration::from_secs(5), connect_b)
        .await
        .expect(
            "a second connection never got hello_ack within 5s -- it is blocked behind the \
             wedged predecessor's out_rx lock, exactly the C1 bug",
        );

    // B must actually be SERVED, not just handshaken: a live ping/pong round
    // trip proves `run_frame_loop`'s main `select!` is running for B, not
    // stuck somewhere before entering its loop.
    conn_b
        .send(Message::Text(
            serde_json::to_string(&Frame::Ping(PingPong { nonce: "wedge-test".into() })).unwrap(),
        ))
        .await
        .unwrap();
    let pong = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match conn_b.next().await.unwrap().unwrap() {
                Message::Text(t) => match serde_json::from_str::<Frame>(&t).unwrap() {
                    Frame::Pong(p) => break p,
                    other => panic!("expected pong, got {other:?}"),
                },
                _ => continue,
            }
        }
    })
    .await
    .expect("connection B never answered a ping -- it authenticated but is not being served");
    assert_eq!(pong.nonce, "wedge-test");

    // The predecessor must be genuinely gone, not merely bypassed: its
    // socket should now be closed (the relay aborted its whole connection
    // task, which drops the WebSocket). A read on A's stream must not hang.
    let mut conn_a = conn_a;
    let a_closed = tokio::time::timeout(Duration::from_secs(3), conn_a.next()).await;
    match a_closed {
        Ok(Some(Ok(Message::Close(_)))) | Ok(None) | Ok(Some(Err(_))) => {}
        other => panic!(
            "connection A's socket was still open and silent after eviction, not actually torn \
             down: {other:?}"
        ),
    }
}

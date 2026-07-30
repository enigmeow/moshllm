use crate::auth::verify;
use crate::config::Config;
use crate::relay::devices::DeviceRegistry;
use crate::relay::eventlog::EventLog;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::State;
use axum::response::Response;
use axum::routing::get;
use axum::Router;
use futures_util::{SinkExt, StreamExt};
use moshllm_proto::{AuthChallenge, Frame, HelloAck};
use std::sync::Arc;

pub const PROTOCOL_VERSION: u32 = 1;

#[derive(Clone)]
pub struct RelayState {
    pub cfg: Config,
    pub log: Arc<EventLog>,
    pub devices: Arc<DeviceRegistry>,
}

pub async fn serve(
    cfg: Config,
    log: Arc<EventLog>,
    devices: Arc<DeviceRegistry>,
) -> anyhow::Result<()> {
    let bind = cfg.relay_bind;
    let state = RelayState { cfg, log, devices };
    let app = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/link", get(upgrade))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind(bind).await?;
    tracing::info!(%bind, "relay listening");
    axum::serve(listener, app).await?;
    Ok(())
}

/// Cap on inbound WebSocket message/frame size, applied before any auth check.
/// The relay is internet-facing (a self-hosted VPS behind public `wss://`), so an
/// unauthenticated peer must not be able to make it buffer arbitrary amounts of
/// data per connection. 1 MiB comfortably covers handshake frames (a few hundred
/// bytes); whether it is enough for `start_request` bodies once Task 12 wires the
/// frame loop is an open question flagged in the Task 10 fix report.
const MAX_INBOUND_MESSAGE_BYTES: usize = 1 << 20;

async fn upgrade(ws: WebSocketUpgrade, State(state): State<RelayState>) -> Response {
    ws.max_message_size(MAX_INBOUND_MESSAGE_BYTES)
        .max_frame_size(MAX_INBOUND_MESSAGE_BYTES)
        .on_upgrade(move |socket| async move {
            if let Err(e) = session(socket, state).await {
                tracing::warn!(error = %e, "link session ended");
            }
        })
}

/// Run the handshake, then hand off to the frame loop.
async fn session(socket: WebSocket, state: RelayState) -> anyhow::Result<()> {
    let (mut sink, mut stream) = socket.split();

    // 1. Expect `hello`.
    let hello = match next_frame(&mut stream).await? {
        Frame::Hello(h) => h,
        other => anyhow::bail!("expected hello, got {other:?}"),
    };
    if hello.protocol_version != PROTOCOL_VERSION {
        anyhow::bail!(
            "protocol version mismatch: gateway {} relay {}",
            hello.protocol_version,
            PROTOCOL_VERSION
        );
    }

    // 2. Issue the challenge.
    let nonce = verify::new_nonce();
    let server_time = now_rfc3339();
    send(
        &mut sink,
        &Frame::AuthChallenge(AuthChallenge {
            client_id: hello.client_id.clone(),
            nonce: nonce.clone(),
            server_time: server_time.clone(),
        }),
    )
    .await?;

    // 3. Verify the response.
    let resp = match next_frame(&mut stream).await? {
        Frame::AuthResponse(r) => r,
        other => anyhow::bail!("expected auth_response, got {other:?}"),
    };
    if resp.client_id != hello.client_id {
        anyhow::bail!(
            "client_id mismatch: hello claimed {}, auth_response claimed {}",
            hello.client_id,
            resp.client_id
        );
    }
    let Some(pubkey) = state.devices.public_key_for(&resp.client_id) else {
        anyhow::bail!("unknown device {}", resp.client_id);
    };
    let ok = verify::verify_challenge(
        pubkey,
        &resp.signature,
        &nonce,
        &resp.timestamp,
        &resp.client_id,
        PROTOCOL_VERSION,
    );
    if !ok {
        anyhow::bail!("signature verification failed for {}", resp.client_id);
    }
    tracing::info!(client_id = %resp.client_id, "device authenticated");

    // 4. Accept.
    send(
        &mut sink,
        &Frame::HelloAck(HelloAck {
            protocol_version: PROTOCOL_VERSION,
            relay_id: "relay_local".into(),
            server_time,
        }),
    )
    .await?;

    crate::relay::registry::run_frame_loop(sink, stream, state, resp.client_id).await
}

async fn next_frame(
    stream: &mut futures_util::stream::SplitStream<WebSocket>,
) -> anyhow::Result<Frame> {
    loop {
        match stream.next().await {
            Some(Ok(Message::Text(t))) => return Ok(serde_json::from_str(&t)?),
            Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => continue,
            Some(Ok(Message::Close(_))) | None => anyhow::bail!("link closed during handshake"),
            Some(Ok(Message::Binary(_))) => anyhow::bail!("binary frames are not used in v0"),
            Some(Err(e)) => return Err(e.into()),
        }
    }
}

pub async fn send(
    sink: &mut futures_util::stream::SplitSink<WebSocket, Message>,
    frame: &Frame,
) -> anyhow::Result<()> {
    sink.send(Message::Text(serde_json::to_string(frame)?)).await?;
    Ok(())
}

pub fn now_rfc3339() -> String {
    time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".into())
}

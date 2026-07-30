use crate::auth::device::DeviceKey;
use crate::config::Config;
use crate::relay::ws::PROTOCOL_VERSION;
use futures_util::{SinkExt, StreamExt};
use moshllm_proto::{AuthResponse, Frame, Hello};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::tungstenite::Message;

/// Reconnect delay for the given consecutive-failure count.
pub fn backoff(attempt: u32) -> Duration {
    let ms = 250u64.saturating_mul(1u64 << attempt.min(7));
    Duration::from_millis(ms.min(30_000))
}

#[derive(Clone)]
pub struct LinkHandle {
    outbound: mpsc::Sender<Frame>,
    connected: Arc<AtomicBool>,
}

impl LinkHandle {
    /// Queue a frame. Returns false if the link is down or the queue is full —
    /// callers must be able to re-derive the frame from the journal, which they
    /// can, because every frame they send corresponds to journaled state.
    pub fn send(&self, frame: Frame) -> bool {
        self.outbound.try_send(frame).is_ok()
    }

    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::SeqCst)
    }

    pub fn spawn(
        cfg: Config,
        key: Arc<DeviceKey>,
        inbound: mpsc::Sender<Frame>,
        connected_tx: watch::Sender<bool>,
    ) -> LinkHandle {
        let (outbound_tx, mut outbound_rx) = mpsc::channel::<Frame>(1024);
        let connected = Arc::new(AtomicBool::new(false));
        let handle = LinkHandle { outbound: outbound_tx, connected: connected.clone() };

        tokio::spawn(async move {
            let mut attempt = 0u32;
            loop {
                match connect_once(&cfg, &key, &inbound, &mut outbound_rx, &connected, &connected_tx)
                    .await
                {
                    Ok(()) => {
                        tracing::warn!("link closed cleanly; reconnecting");
                        attempt = 0;
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, attempt, "link failed; reconnecting");
                        attempt = attempt.saturating_add(1);
                    }
                }
                connected.store(false, Ordering::SeqCst);
                let _ = connected_tx.send(false);
                tokio::time::sleep(backoff(attempt)).await;
            }
        });

        handle
    }
}

async fn connect_once(
    cfg: &Config,
    key: &DeviceKey,
    inbound: &mpsc::Sender<Frame>,
    outbound_rx: &mut mpsc::Receiver<Frame>,
    connected: &Arc<AtomicBool>,
    connected_tx: &watch::Sender<bool>,
) -> anyhow::Result<()> {
    let (ws, _) = tokio_tungstenite::connect_async(&cfg.relay_url).await?;
    let (mut sink, mut stream) = ws.split();

    // Handshake.
    let client_id = key.client_id();
    send_frame(
        &mut sink,
        &Frame::Hello(Hello {
            protocol_version: PROTOCOL_VERSION,
            client_id: client_id.clone(),
            auth_kind: "ed25519-challenge".into(),
        }),
    )
    .await?;

    let challenge = match recv_frame(&mut stream).await? {
        Frame::AuthChallenge(c) => c,
        other => anyhow::bail!("expected auth_challenge, got {other:?}"),
    };
    let timestamp = crate::relay::ws::now_rfc3339();
    let signature =
        key.sign_challenge(&challenge.nonce, &timestamp, &client_id, PROTOCOL_VERSION);
    send_frame(
        &mut sink,
        &Frame::AuthResponse(AuthResponse {
            client_id: client_id.clone(),
            timestamp,
            signature_alg: "ed25519".into(),
            signature,
        }),
    )
    .await?;

    match recv_frame(&mut stream).await? {
        Frame::HelloAck(_) => {}
        other => anyhow::bail!("expected hello_ack, got {other:?}"),
    }

    // Drain anything queued while we were down: it is stale by definition.
    while outbound_rx.try_recv().is_ok() {}

    connected.store(true, Ordering::SeqCst);
    let _ = connected_tx.send(true);
    tracing::info!(client_id = %client_id, "link established");

    // Pump both directions until either side stops.
    loop {
        tokio::select! {
            out = outbound_rx.recv() => match out {
                Some(f) => send_frame(&mut sink, &f).await?,
                None => return Ok(()),
            },
            inb = stream.next() => match inb {
                Some(Ok(Message::Text(t))) => {
                    let frame: Frame = serde_json::from_str(&t)?;
                    if inbound.send(frame).await.is_err() {
                        return Ok(());
                    }
                }
                Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => {}
                Some(Ok(Message::Close(_))) | None => return Ok(()),
                Some(Ok(_)) => {}
                Some(Err(e)) => return Err(e.into()),
            },
        }
    }
}

type Sink = futures_util::stream::SplitSink<
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    Message,
>;
type Stream = futures_util::stream::SplitStream<
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
>;

async fn send_frame(sink: &mut Sink, frame: &Frame) -> anyhow::Result<()> {
    sink.send(Message::Text(serde_json::to_string(frame)?.into())).await?;
    Ok(())
}

async fn recv_frame(stream: &mut Stream) -> anyhow::Result<Frame> {
    loop {
        match stream.next().await {
            Some(Ok(Message::Text(t))) => return Ok(serde_json::from_str(&t)?),
            Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => continue,
            Some(Ok(Message::Close(_))) | None => anyhow::bail!("link closed"),
            Some(Ok(_)) => continue,
            Some(Err(e)) => return Err(e.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_grows_then_caps() {
        assert_eq!(backoff(0), Duration::from_millis(250));
        assert_eq!(backoff(1), Duration::from_millis(500));
        assert_eq!(backoff(2), Duration::from_millis(1000));
        assert!(backoff(20) <= Duration::from_secs(30), "must cap");
        assert_eq!(backoff(20), Duration::from_secs(30));
    }

    #[test]
    fn backoff_is_never_zero() {
        for attempt in 0..40 {
            assert!(backoff(attempt) >= Duration::from_millis(250));
        }
    }
}

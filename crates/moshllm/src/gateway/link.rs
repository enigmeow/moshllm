use crate::auth::device::DeviceKey;
use crate::config::Config;
use crate::relay::ws::PROTOCOL_VERSION;
use futures_util::{SinkExt, StreamExt};
use moshllm_proto::{AuthResponse, Frame, Hello, PingPong};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio_tungstenite::tungstenite::Message;

/// Cadence of this gateway's own periodic keepalive `Frame::Ping` over the
/// `/link` WebSocket -- independent of `Config::ping_interval`, which paces
/// an entirely different keepalive (SSE `ping` events to Claude Code, on the
/// localhost connection). Exists so the relay's read-idle deadline
/// (`relay::registry::LINK_IDLE_TIMEOUT`) has legitimate periodic traffic to
/// reset against even when there is no in-flight request -- see C1 in the
/// final review. Before this existed, the gateway sent nothing at all while
/// idle, so the relay had no way to distinguish "quiet but fine" from
/// "wedged" without either false-positive disconnecting a healthy idle link
/// or never detecting a genuinely dead one.
const LINK_PING_INTERVAL: Duration = Duration::from_secs(10);

/// Reconnect delay for the given consecutive-failure count.
pub fn backoff(attempt: u32) -> Duration {
    let ms = 250u64.saturating_mul(1u64 << attempt.min(7));
    Duration::from_millis(ms.min(30_000))
}

/// How one `connect_once` attempt ended, once it has gotten far enough to
/// distinguish these cases (a pre-handshake failure is always `Err` and
/// never reaches this type).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LinkOutcome {
    /// Either side of the local wiring is gone -- every `LinkHandle` was
    /// dropped (nobody left to send outbound frames) or the inbound
    /// consumer dropped its receiver (nobody left to read inbound frames).
    /// Either way there is no longer anything to serve. The reconnect loop
    /// must stop, not treat this as a failure to retry: retrying here means
    /// reconnecting to the relay -- which bounds concurrent handshakes to 4
    /// and enforces a 10-second handshake deadline -- roughly every 250ms
    /// forever, for a link nobody is using.
    Terminal,
    /// The handshake completed and at least one frame flowed in either
    /// direction before the connection closed. A genuine mid-session drop
    /// (the tunnel case this whole module exists for); reset backoff.
    ClosedAfterTraffic,
    /// The handshake completed but the connection closed before any frame
    /// flowed. Indistinguishable from a healthy session only in that both
    /// follow a successful `hello_ack` -- this one accepted the gateway and
    /// then dropped it immediately, which is not healthy. Treated like a
    /// failure so backoff still escalates.
    ClosedWithoutTraffic,
}

/// Pure decision: given how the last `connect_once` attempt ended and the
/// current `attempt` counter, compute the next `attempt` counter and whether
/// the reconnect loop should keep going. Kept separate from `connect_once`
/// and `LinkHandle::spawn` so this is the single place the
/// terminal-vs-retry, reset-vs-increment decision lives, and so it is
/// unit-testable without a live WebSocket.
fn reconnect_decision(outcome: &anyhow::Result<LinkOutcome>, attempt: u32) -> (u32, bool) {
    match outcome {
        Ok(LinkOutcome::Terminal) => (attempt, false),
        Ok(LinkOutcome::ClosedAfterTraffic) => (0, true),
        Ok(LinkOutcome::ClosedWithoutTraffic) => (attempt.saturating_add(1), true),
        Err(_) => (attempt.saturating_add(1), true),
    }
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
                let outcome =
                    connect_once(&cfg, &key, &inbound, &mut outbound_rx, &connected, &connected_tx)
                        .await;
                connected.store(false, Ordering::SeqCst);
                let _ = connected_tx.send(false);

                match &outcome {
                    Ok(LinkOutcome::Terminal) => {
                        tracing::info!("no LinkHandle remains; exiting reconnect loop");
                    }
                    Ok(LinkOutcome::ClosedAfterTraffic) => {
                        tracing::warn!("link closed cleanly after exchanging frames; reconnecting");
                    }
                    Ok(LinkOutcome::ClosedWithoutTraffic) => {
                        tracing::warn!(
                            attempt,
                            "link closed before exchanging any frames; backing off"
                        );
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, attempt, "link failed; reconnecting");
                    }
                }

                let (next_attempt, keep_going) = reconnect_decision(&outcome, attempt);
                attempt = next_attempt;
                if !keep_going {
                    return;
                }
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
) -> anyhow::Result<LinkOutcome> {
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

    // Pump both directions until either side stops. `saw_traffic` records
    // whether any application frame flowed in either direction, so a close
    // can be classified as a genuine mid-session drop (reset backoff) versus
    // a session accepted and immediately dropped with nothing exchanged
    // (treat like a failure) -- see `reconnect_decision`. WebSocket-level
    // ping/pong is not application traffic and does not set it -- and
    // neither does this loop's own `Frame::Ping`/`Frame::Pong` keepalive
    // exchange (see `LINK_PING_INTERVAL`'s doc comment): if it did, nearly
    // every session would look like it exchanged "real" traffic within one
    // interval of connecting, and `pump_exit_outcome`'s
    // `ClosedWithoutTraffic` classification -- meant to catch a session that
    // connected then was immediately and uselessly dropped -- would almost
    // never fire, weakening backoff exactly when a flaky relay deserves it
    // most.
    //
    // Both "nobody left to serve" doors -- the outbound `LinkHandle` being
    // gone and the inbound consumer's receiver being gone -- are routed
    // through `pump_exit_outcome`, which gives them the same precedence over
    // `saw_traffic`: terminal wins even if real traffic already flowed, so
    // neither door can be misclassified as a retryable close and reset
    // backoff into a reconnect storm.
    let mut saw_traffic = false;
    let mut keepalive = tokio::time::interval(LINK_PING_INTERVAL);
    keepalive.tick().await; // consume the immediate first tick; connecting itself proves liveness
    loop {
        tokio::select! {
            out = outbound_rx.recv() => match out {
                Some(f) => {
                    send_frame(&mut sink, &f).await?;
                    saw_traffic = true;
                }
                None => return Ok(pump_exit_outcome(true, false, saw_traffic)),
            },
            _ = keepalive.tick() => {
                send_frame(
                    &mut sink,
                    &Frame::Ping(PingPong { nonce: crate::auth::verify::new_nonce() }),
                )
                .await?;
            }
            inb = stream.next() => match inb {
                Some(Ok(Message::Text(t))) => {
                    let frame: Frame = serde_json::from_str(&t)?;
                    if !matches!(frame, Frame::Ping(_) | Frame::Pong(_)) {
                        saw_traffic = true;
                    }
                    if inbound.send(frame).await.is_err() {
                        return Ok(pump_exit_outcome(false, true, saw_traffic));
                    }
                }
                Some(Ok(Message::Ping(_))) | Some(Ok(Message::Pong(_))) => {}
                Some(Ok(Message::Close(_))) | None => {
                    return Ok(pump_exit_outcome(false, false, saw_traffic));
                }
                Some(Ok(_)) => {}
                Some(Err(e)) => return Err(e.into()),
            },
        }
    }
}

/// Pure classification of a post-handshake pump-loop exit into a
/// `LinkOutcome`. `outbound_handle_gone` (every `LinkHandle` dropped) and
/// `inbound_consumer_gone` (the inbound receiver dropped) both mean nobody
/// is left to serve and take precedence over `saw_traffic`: either one
/// yields `Terminal` even if traffic already flowed, so a session that hits
/// one of these conditions after exchanging frames cannot be misclassified
/// as a retryable close and reset backoff. Kept separate from the async pump
/// loop so this precedence rule is unit-testable without a live socket.
fn pump_exit_outcome(
    outbound_handle_gone: bool,
    inbound_consumer_gone: bool,
    saw_traffic: bool,
) -> LinkOutcome {
    if outbound_handle_gone || inbound_consumer_gone {
        LinkOutcome::Terminal
    } else if saw_traffic {
        LinkOutcome::ClosedAfterTraffic
    } else {
        LinkOutcome::ClosedWithoutTraffic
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
    sink.send(Message::Text(serde_json::to_string(frame)?)).await?;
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

    #[test]
    fn terminal_stops_the_loop_without_touching_attempt() {
        let (next, keep_going) = reconnect_decision(&Ok(LinkOutcome::Terminal), 5);
        assert_eq!(next, 5, "attempt is moot once the loop is stopping, but must not be reset");
        assert!(!keep_going, "dropping every LinkHandle must stop the reconnect loop");
    }

    #[test]
    fn traffic_before_close_resets_backoff() {
        let (next, keep_going) = reconnect_decision(&Ok(LinkOutcome::ClosedAfterTraffic), 5);
        assert_eq!(next, 0, "a genuine mid-session drop should reset backoff");
        assert!(keep_going);
    }

    #[test]
    fn empty_close_backs_off_like_a_failure() {
        let (next, keep_going) = reconnect_decision(&Ok(LinkOutcome::ClosedWithoutTraffic), 5);
        assert_eq!(
            next, 6,
            "a session accepted and immediately dropped with zero frames must not reset backoff"
        );
        assert!(keep_going);
    }

    #[test]
    fn handshake_or_transport_error_backs_off() {
        let (next, keep_going) = reconnect_decision(&Err(anyhow::anyhow!("boom")), 5);
        assert_eq!(next, 6);
        assert!(keep_going);
    }

    #[test]
    fn terminal_takes_priority_at_attempt_zero_too() {
        // Regression guard for the "no LinkHandle remains" path being hit on
        // the very first connection attempt, before any failure has ever
        // occurred.
        let (next, keep_going) = reconnect_decision(&Ok(LinkOutcome::Terminal), 0);
        assert_eq!(next, 0);
        assert!(!keep_going);
    }

    #[test]
    fn outbound_handle_gone_is_terminal_regardless_of_traffic() {
        assert_eq!(pump_exit_outcome(true, false, false), LinkOutcome::Terminal);
        assert_eq!(pump_exit_outcome(true, false, true), LinkOutcome::Terminal);
    }

    #[test]
    fn inbound_consumer_gone_before_any_traffic_is_terminal() {
        // The mitigated half of the symmetric case: no frames had flowed
        // yet, so without the terminal fix this would already fall through
        // to ClosedWithoutTraffic (still a retry, just correctly backed
        // off). Confirm it is Terminal instead -- no retry at all.
        assert_eq!(pump_exit_outcome(false, true, false), LinkOutcome::Terminal);
    }

    #[test]
    fn inbound_consumer_gone_after_traffic_is_terminal_not_a_reset() {
        // The unmitigated half of the symmetric case, and the more likely
        // ordering in practice: the consumer exists to receive frames, so
        // by the time its receiver is dropped, traffic has usually already
        // flowed. Without this fix saw_traffic=true would route to
        // ClosedAfterTraffic, resetting `attempt` to 0 and reproducing
        // Finding 1's reconnect-every-250ms storm through this second door.
        assert_eq!(pump_exit_outcome(false, true, true), LinkOutcome::Terminal);
    }

    #[test]
    fn neither_gone_falls_back_to_traffic_based_classification() {
        assert_eq!(pump_exit_outcome(false, false, true), LinkOutcome::ClosedAfterTraffic);
        assert_eq!(pump_exit_outcome(false, false, false), LinkOutcome::ClosedWithoutTraffic);
    }

    #[test]
    fn both_gone_at_once_is_still_terminal() {
        // Not reachable through the current select! (each arm's None/error
        // is mutually exclusive per iteration), but the classification
        // function itself should not have an undefined or surprising answer
        // if it were ever called with both conditions true.
        assert_eq!(pump_exit_outcome(true, true, true), LinkOutcome::Terminal);
    }
}

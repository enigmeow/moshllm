#![allow(dead_code)]

use axum::body::Body;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::post;
use axum::Router;
use moshllm::config::Config;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::broadcast;
use tokio::sync::{Mutex, OwnedMutexGuard};

/// A stub Anthropic that streams SSE blocks on command and counts how many times
/// `/v1/messages` was opened. The count is how §17.3 asserts that a gateway retry
/// does not produce a second upstream request.
#[derive(Clone)]
pub struct StubAnthropic {
    pub calls: Arc<AtomicUsize>,
    tx: broadcast::Sender<Option<String>>,
}

impl StubAnthropic {
    pub async fn start() -> (Self, String) {
        let (tx, _) = broadcast::channel(1024);
        let stub = StubAnthropic { calls: Arc::new(AtomicUsize::new(0)), tx };
        let app = Router::new()
            .route("/v1/messages", post(handle))
            .route("/v1/messages/count_tokens", post(count_tokens))
            .with_state(stub.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (stub, format!("http://{addr}"))
    }

    /// Push one SSE block to every open upstream response.
    pub fn emit(&self, block: &str) {
        let _ = self.tx.send(Some(block.to_string()));
    }

    /// End every open upstream response.
    pub fn finish(&self) {
        let _ = self.tx.send(None);
    }

    pub fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

async fn handle(State(stub): State<StubAnthropic>, _body: String) -> Response {
    stub.calls.fetch_add(1, Ordering::SeqCst);
    let mut rx = stub.tx.subscribe();
    let (tx, out_rx) = tokio::sync::mpsc::channel::<Result<String, std::io::Error>>(256);
    tokio::spawn(async move {
        while let Ok(msg) = rx.recv().await {
            match msg {
                Some(block) => {
                    if tx.send(Ok(block)).await.is_err() {
                        return;
                    }
                }
                None => return,
            }
        }
    });
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/event-stream")
        .body(Body::from_stream(tokio_stream::wrappers::ReceiverStream::new(out_rx)))
        .unwrap()
}

async fn count_tokens(State(stub): State<StubAnthropic>, _body: String) -> Response {
    stub.calls.fetch_add(1, Ordering::SeqCst);
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/json")
        .body(Body::from(r#"{"input_tokens":42}"#))
        .unwrap()
}

/// Serializes the section of `Harness::start` that reads and writes
/// `MOSHLLM_ANTHROPIC_BASE`.
///
/// `relay::upstream::anthropic_base()` reads that variable fresh on every
/// upstream call (see its doc comment) and `std::env::set_var` mutates
/// process-global state, not per-task state. Cargo gives each `tests/*.rs`
/// file its own OS process, so this only matters for multiple
/// `#[tokio::test]` functions living in one file -- exactly the shape
/// Tasks 17-18 use (`outage.rs`, `concurrency.rs`, `credentials.rs`). Without
/// this lock, two harnesses racing to start in the same process could each
/// set the variable to their own stub's URL, and whichever write lands last
/// wins for every relay in that process until it changes again -- silently
/// routing one test's upstream calls into a different test's stub and
/// corrupting both tests' `call_count()` assertions.
///
/// Held for the harness's entire lifetime, not just around `set_var`:
/// the gateway can dispatch upstream requests (retries, reconnect-driven
/// resends) for as long as the harness runs, and every one of those calls
/// reads the same global variable this lock protects.
static ANTHROPIC_BASE_LOCK: OnceLock<Arc<Mutex<()>>> = OnceLock::new();

fn anthropic_base_lock() -> Arc<Mutex<()>> {
    ANTHROPIC_BASE_LOCK.get_or_init(|| Arc::new(Mutex::new(()))).clone()
}

/// A full in-process stack: stub Anthropic, relay, gateway.
pub struct Harness {
    pub gateway_url: String,
    pub anthropic: StubAnthropic,
    /// Convenience alias for `anthropic.calls` — same counter, same `Arc`.
    pub anthropic_calls: Arc<AtomicUsize>,
    pub cfg: Config,
    pub relay_log: Arc<moshllm::relay::eventlog::EventLog>,
    pub gateway_journal: Arc<moshllm::gateway::journal::Journal>,
    /// Dropping this aborts the relay listener, simulating a tunnel outage.
    relay_abort: Option<tokio::task::AbortHandle>,
    /// See `ANTHROPIC_BASE_LOCK`. Released when the `Harness` is dropped, so
    /// the next `Harness::start` in this process cannot race this one's
    /// `MOSHLLM_ANTHROPIC_BASE` value.
    _anthropic_base_guard: OwnedMutexGuard<()>,
}

/// Ceiling on how long `Harness::start` waits for the gateway<->relay
/// WebSocket handshake to complete before giving up. Generous: on a healthy
/// loopback connection the handshake is two round trips of sub-kilobyte
/// frames plus one signature verification (see `relay::ws::HANDSHAKE_TIMEOUT`
/// for the same reasoning applied to the real deadline).
const LINK_READY_TIMEOUT: Duration = Duration::from_secs(5);

impl Harness {
    pub async fn start() -> Harness {
        // Acquired before anything else touches MOSHLLM_ANTHROPIC_BASE. See
        // ANTHROPIC_BASE_LOCK's doc comment.
        let anthropic_base_guard = anthropic_base_lock().lock_owned().await;

        let dir = std::env::temp_dir().join(format!(
            "moshllm-h-{}",
            moshllm::auth::verify::new_nonce().replace(['-', '_'], "")
        ));
        std::fs::create_dir_all(&dir).unwrap();

        let (anthropic, anthropic_url) = StubAnthropic::start().await;
        std::env::set_var("MOSHLLM_ANTHROPIC_BASE", &anthropic_url);

        let mut cfg = Config::default();
        cfg.journal_path = dir.join("gateway.db");
        cfg.eventlog_path = dir.join("relay.db");
        cfg.device_key_path = dir.join("device.ed25519");
        cfg.ping_interval = std::time::Duration::from_millis(200);
        cfg.gateway_bind = "127.0.0.1:0".parse().unwrap();
        cfg.relay_bind = "127.0.0.1:0".parse().unwrap();

        let key = Arc::new(
            moshllm::auth::device::DeviceKey::load_or_create(&cfg.device_key_path).unwrap(),
        );
        let devices = Arc::new(moshllm::relay::devices::DeviceRegistry::from_keys([
            key.public_key_b64()
        ]));
        let relay_log = Arc::new(
            moshllm::relay::eventlog::EventLog::open(&cfg.eventlog_path).await.unwrap(),
        );

        // Bind the relay first so we know its port.
        let relay_listener = tokio::net::TcpListener::bind(cfg.relay_bind).await.unwrap();
        let relay_addr = relay_listener.local_addr().unwrap();
        cfg.relay_url = format!("ws://{relay_addr}/link");
        let relay_task = {
            let cfg = cfg.clone();
            let log = relay_log.clone();
            tokio::spawn(async move {
                moshllm::relay::ws::serve_on(relay_listener, cfg, log, devices).await.unwrap();
            })
        };

        let gateway_journal = Arc::new(
            moshllm::gateway::journal::Journal::open(&cfg.journal_path).await.unwrap(),
        );
        let streams = moshllm::gateway::router::Router::new();
        let (inbound_tx, inbound_rx) = tokio::sync::mpsc::channel(4096);
        let (connected_tx, connected_rx) = tokio::sync::watch::channel(false);
        let link = moshllm::gateway::link::LinkHandle::spawn(
            cfg.clone(),
            key,
            inbound_tx,
            connected_tx,
        );
        moshllm::gateway::inbound::spawn(
            cfg.clone(),
            gateway_journal.clone(),
            streams.clone(),
            link.clone(),
            inbound_rx,
            connected_rx,
        );

        // Kept so we can poll real readiness below instead of guessing a
        // sleep duration; `link` itself is moved into `GatewayState` next.
        let ready_link = link.clone();

        let gw_listener = tokio::net::TcpListener::bind(cfg.gateway_bind).await.unwrap();
        let gw_addr = gw_listener.local_addr().unwrap();
        {
            let state = moshllm::gateway::http::GatewayState {
                cfg: cfg.clone(),
                journal: gateway_journal.clone(),
                streams,
                link,
            };
            tokio::spawn(async move {
                moshllm::gateway::http::serve_on(gw_listener, state).await.unwrap();
            });
        }

        // Wait for the gateway<->relay WebSocket handshake to actually
        // complete, instead of sleeping a fixed duration and hoping. A fixed
        // sleep either wastes time on a fast machine or flakes on a slow or
        // loaded one -- `LinkHandle::is_connected()` becomes true the instant
        // `connect_once` receives `hello_ack` (see gateway/link.rs), so
        // polling it is an exact readiness signal for what every caller of
        // `Harness::start` actually needs: the link is up before the test
        // issues its first request.
        let became_ready = tokio::time::timeout(LINK_READY_TIMEOUT, async {
            while !ready_link.is_connected() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        assert!(
            became_ready.is_ok(),
            "gateway<->relay link did not establish within {LINK_READY_TIMEOUT:?}"
        );

        let anthropic_calls = anthropic.calls.clone();
        Harness {
            gateway_url: format!("http://{gw_addr}"),
            anthropic,
            anthropic_calls,
            cfg,
            relay_log,
            gateway_journal,
            relay_abort: Some(relay_task.abort_handle()),
            _anthropic_base_guard: anthropic_base_guard,
        }
    }

    /// Kill the relay listener. Open upstream tasks die with it, so use this only
    /// for tests that assert reconnect behavior, not upstream continuity.
    pub fn drop_link(&mut self) {
        if let Some(h) = self.relay_abort.take() {
            h.abort();
        }
    }
}

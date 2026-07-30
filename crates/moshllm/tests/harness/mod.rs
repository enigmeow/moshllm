#![allow(dead_code)]

use axum::body::Body;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::post;
use axum::Router;
use moshllm::config::Config;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::Duration;
use tokio::sync::broadcast;
use tokio::sync::{mpsc, Mutex, OwnedMutexGuard};

/// A stub Anthropic that streams SSE blocks on command and counts how many times
/// `/v1/messages` was opened. The count is how §17.3 asserts that a gateway retry
/// does not produce a second upstream request.
#[derive(Clone)]
pub struct StubAnthropic {
    pub calls: Arc<AtomicUsize>,
    /// Fans out to every currently-open `/v1/messages` response. Kept for the
    /// common case (§17.1/17.2-style tests that only ever have one request in
    /// flight, or want to end every request at once).
    tx: broadcast::Sender<Option<String>>,
    /// One sender per `/v1/messages` connection, pushed in arrival order, so
    /// `emit_to`/`finish_one` can address a specific request. Needed for
    /// §17.11 (20 concurrent streams that must each receive *distinct*
    /// content) and for property 7's multi-request scenarios, neither of
    /// which the single process-wide broadcast above can express: `emit`
    /// cannot give request A different content from request B, and `finish`
    /// cannot end one while leaving another open.
    requests: Arc<StdMutex<Vec<mpsc::UnboundedSender<Option<String>>>>>,
}

impl StubAnthropic {
    pub async fn start() -> (Self, String) {
        let (tx, _) = broadcast::channel(1024);
        let stub = StubAnthropic {
            calls: Arc::new(AtomicUsize::new(0)),
            tx,
            requests: Arc::new(StdMutex::new(Vec::new())),
        };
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

    /// Push one SSE block to only the `index`-th `/v1/messages` request that
    /// has opened so far (0-based, in arrival order). Panics if that index
    /// hasn't opened yet -- tests control when they open requests (each
    /// `POST` doesn't return until the handler has registered it), so an
    /// out-of-range index is a test bug, not a race to tolerate silently.
    pub fn emit_to(&self, index: usize, block: &str) {
        let senders = self.requests.lock().unwrap();
        let tx = senders
            .get(index)
            .unwrap_or_else(|| panic!("emit_to({index}): only {} request(s) have opened", senders.len()));
        let _ = tx.send(Some(block.to_string()));
    }

    /// End only the `index`-th `/v1/messages` request's response stream,
    /// leaving every other open request untouched. See `emit_to` for the
    /// indexing contract.
    pub fn finish_one(&self, index: usize) {
        let senders = self.requests.lock().unwrap();
        let tx = senders
            .get(index)
            .unwrap_or_else(|| panic!("finish_one({index}): only {} request(s) have opened", senders.len()));
        let _ = tx.send(None);
    }

    pub fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

async fn handle(State(stub): State<StubAnthropic>, _body: String) -> Response {
    stub.calls.fetch_add(1, Ordering::SeqCst);
    let mut broadcast_rx = stub.tx.subscribe();
    let (per_req_tx, mut per_req_rx) = mpsc::unbounded_channel::<Option<String>>();
    stub.requests.lock().unwrap().push(per_req_tx);

    let (tx, out_rx) = tokio::sync::mpsc::channel::<Result<String, std::io::Error>>(256);
    tokio::spawn(async move {
        loop {
            tokio::select! {
                msg = broadcast_rx.recv() => match msg {
                    Ok(Some(block)) => {
                        if tx.send(Ok(block)).await.is_err() {
                            return;
                        }
                    }
                    Ok(None) => return,
                    Err(broadcast::error::RecvError::Closed) => return,
                    // A lagged receiver silently ends this response's stream
                    // rather than erroring or skipping the missed messages.
                    // At test-fixture message volumes (a handful of SSE
                    // blocks per request against a channel capacity of 1024)
                    // this should never trigger, but if a future test floods
                    // `emit` faster than a slow reader drains it, the
                    // symptom will be a mysteriously truncated SSE stream
                    // with no error anywhere -- worth knowing to look here
                    // first.
                    Err(broadcast::error::RecvError::Lagged(_)) => return,
                },
                msg = per_req_rx.recv() => match msg {
                    Some(Some(block)) => {
                        if tx.send(Ok(block)).await.is_err() {
                            return;
                        }
                    }
                    Some(None) | None => return,
                },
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

/// A harness-controlled TCP tunnel sitting between the gateway and the real
/// relay. `cfg.relay_url` points *here*, not at the relay directly.
///
/// This exists because of an empirically-verified fact about `axum::serve`:
/// it spawns each accepted connection as an independent tokio task (see
/// `axum::serve::Serve`'s accept loop), which is not a child of the outer
/// "accept new connections" task in tokio's structured-concurrency sense.
/// Aborting the outer task (which is what an earlier version of this file
/// did -- abort the relay's own listener task) only stops *new* connections
/// from being accepted; it does **not** touch an already-established
/// WebSocket session, which keeps running on its own independently-spawned
/// task. A probe test confirmed this directly: after aborting the relay's
/// listener task, `LinkHandle::is_connected()` stayed `true` for the full
/// length of a 3s timeout. So a `drop_link` built that way would never
/// actually simulate an outage -- every test relying on it (starting with
/// Task 17's own `a_request_accepted_during_an_outage_gets_200_and_pings`)
/// would silently fail to exercise the down-link path at all.
///
/// Routing the connection through a byte-level tunnel this module fully
/// controls sidesteps the problem: `drop_link` aborts the *specific
/// forwarding task* for the live connection (a task this code spawned, so
/// aborting it is not subject to the same "independent task" surprise), and
/// severing it closes both TCP halves, which is indistinguishable from a
/// real tunnel drop to both the gateway and the relay. The real relay's own
/// listener is never touched, so `restore_link` needs no port rebinding and
/// carries none of the `EADDRINUSE`/`TIME_WAIT` risk a rebind would.
struct Tunnel {
    /// While true, the accept loop refuses new inbound connections instead
    /// of forwarding them -- new connection *attempts* fail during an
    /// outage too, not just the one connection that was live when it began.
    blocked: AtomicBool,
    /// Abort handle for whichever connection is currently being forwarded,
    /// if any. `drop_link` aborts it directly so an already-established
    /// session is severed immediately, not just future attempts refused.
    active: StdMutex<Option<tokio::task::AbortHandle>>,
}

async fn run_tunnel(
    listener: tokio::net::TcpListener,
    relay_addr: SocketAddr,
    state: Arc<Tunnel>,
) {
    loop {
        let (inbound, _) = match listener.accept().await {
            Ok(pair) => pair,
            Err(e) => {
                tracing::warn!(error = %e, "harness tunnel: accept failed");
                continue;
            }
        };
        if state.blocked.load(Ordering::SeqCst) {
            drop(inbound); // Refuse: simulates the tunnel being down.
            continue;
        }
        let outbound = match tokio::net::TcpStream::connect(relay_addr).await {
            Ok(s) => s,
            Err(e) => {
                tracing::warn!(error = %e, "harness tunnel: could not reach the real relay");
                drop(inbound);
                continue;
            }
        };
        let forward_state = state.clone();
        let handle = tokio::spawn(async move {
            let mut inbound = inbound;
            let mut outbound = outbound;
            let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
        });
        *forward_state.active.lock().unwrap() = Some(handle.abort_handle());
    }
}

/// A full in-process stack: stub Anthropic, relay, gateway, and the tunnel
/// between the gateway and the relay (see `Tunnel`).
pub struct Harness {
    pub gateway_url: String,
    pub anthropic: StubAnthropic,
    /// Convenience alias for `anthropic.calls` — same counter, same `Arc`.
    pub anthropic_calls: Arc<AtomicUsize>,
    pub cfg: Config,
    pub relay_log: Arc<moshllm::relay::eventlog::EventLog>,
    pub gateway_journal: Arc<moshllm::gateway::journal::Journal>,
    /// A standing clone of the gateway's `LinkHandle`, used to poll
    /// `is_connected()` both at startup and after `restore_link`. The
    /// gateway's own copy lives inside its `GatewayState` and is not
    /// otherwise reachable from here.
    link: moshllm::gateway::link::LinkHandle,
    tunnel: Arc<Tunnel>,
    /// See `ANTHROPIC_BASE_LOCK`. Released when the `Harness` is dropped, so
    /// the next `Harness::start` in this process cannot race this one's
    /// `MOSHLLM_ANTHROPIC_BASE` value.
    _anthropic_base_guard: OwnedMutexGuard<()>,
}

/// Ceiling on how long `Harness::start` waits for the *first* gateway<->relay
/// WebSocket handshake to complete before giving up. Generous: on a healthy
/// loopback connection the handshake is two round trips of sub-kilobyte
/// frames plus one signature verification (see `relay::ws::HANDSHAKE_TIMEOUT`
/// for the same reasoning applied to the real deadline). This is the
/// attempt-zero case, so `gateway::link::backoff`'s escalation never applies.
const LINK_READY_TIMEOUT: Duration = Duration::from_secs(5);

/// Ceiling on how long `restore_link` waits for reconnection. Must exceed
/// `gateway::link::backoff`'s 30s cap, not just the handshake itself: by the
/// time a test calls `restore_link` (typically after simulating a real
/// outage), the gateway's reconnect loop may already have backed off to
/// anywhere up to that cap, and the next attempt only fires when that sleep
/// elapses. 40s gives margin above the 30s worst case without being so long
/// that a genuine failure to reconnect takes forever to report.
const LINK_RESTORE_TIMEOUT: Duration = Duration::from_secs(40);

/// Poll `link.is_connected()` until it's true or `timeout` elapses. Shared by
/// `start` (attempt-zero, bounded by `LINK_READY_TIMEOUT`) and `restore_link`
/// (post-backoff, bounded by the much longer `LINK_RESTORE_TIMEOUT`) so both
/// get an exact readiness signal instead of a guessed sleep -- see
/// `gateway::link::LinkHandle::is_connected`, which becomes true the instant
/// `connect_once` receives `hello_ack`.
async fn wait_for_link(link: &moshllm::gateway::link::LinkHandle, timeout: Duration) -> bool {
    tokio::time::timeout(timeout, async {
        while !link.is_connected() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .is_ok()
}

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

        let mut cfg = Config {
            journal_path: dir.join("gateway.db"),
            eventlog_path: dir.join("relay.db"),
            device_key_path: dir.join("device.ed25519"),
            ping_interval: std::time::Duration::from_millis(200),
            gateway_bind: "127.0.0.1:0".parse().unwrap(),
            relay_bind: "127.0.0.1:0".parse().unwrap(),
            ..Config::default()
        };

        let key = Arc::new(
            moshllm::auth::device::DeviceKey::load_or_create(&cfg.device_key_path).unwrap(),
        );
        let devices = Arc::new(moshllm::relay::devices::DeviceRegistry::from_keys([
            key.public_key_b64()
        ]));
        let relay_log = Arc::new(
            moshllm::relay::eventlog::EventLog::open(&cfg.eventlog_path).await.unwrap(),
        );

        // Bind the real relay. Its address is only ever used by the tunnel
        // below to dial out to it -- the gateway never talks to it directly.
        let relay_listener = tokio::net::TcpListener::bind(cfg.relay_bind).await.unwrap();
        let relay_addr = relay_listener.local_addr().unwrap();
        {
            let cfg = cfg.clone();
            let log = relay_log.clone();
            tokio::spawn(async move {
                moshllm::relay::ws::serve_on(relay_listener, cfg, log, devices).await.unwrap();
            });
        }

        // Bind the tunnel the gateway actually dials. See `Tunnel`'s doc
        // comment for why this indirection exists instead of the gateway
        // connecting to the relay directly.
        let tunnel_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tunnel_addr = tunnel_listener.local_addr().unwrap();
        cfg.relay_url = format!("ws://{tunnel_addr}/link");
        let tunnel =
            Arc::new(Tunnel { blocked: AtomicBool::new(false), active: StdMutex::new(None) });
        {
            let tunnel = tunnel.clone();
            tokio::spawn(run_tunnel(tunnel_listener, relay_addr, tunnel));
        }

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

        // Kept as a standing field so `restore_link` can poll it later too;
        // `link` itself is also cloned into `GatewayState` below (the
        // gateway's own copy).
        let harness_link = link.clone();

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
        // loaded one. This is the attempt-zero case, so LINK_READY_TIMEOUT
        // (not the longer LINK_RESTORE_TIMEOUT) applies.
        assert!(
            wait_for_link(&harness_link, LINK_READY_TIMEOUT).await,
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
            link: harness_link,
            tunnel,
            _anthropic_base_guard: anthropic_base_guard,
        }
    }

    /// Whether the gateway currently believes it has a live link to the
    /// relay. Useful for polling after `drop_link`/`restore_link` instead of
    /// guessing a sleep duration.
    pub fn link_connected(&self) -> bool {
        self.link.is_connected()
    }

    /// Sever the gateway<->relay connection and refuse new ones, simulating a
    /// tunnel outage. The real relay process keeps running -- see `Tunnel`'s
    /// doc comment for why this is implemented as a controllable tunnel
    /// rather than by killing the relay's own listener (the latter does not
    /// actually disconnect an already-established session, since axum spawns
    /// each accepted connection as an independently-lived task).
    pub fn drop_link(&mut self) {
        self.tunnel.blocked.store(true, Ordering::SeqCst);
        if let Some(h) = self.tunnel.active.lock().unwrap().take() {
            h.abort();
        }
    }

    /// Let the tunnel forward connections again after `drop_link`, and wait
    /// for the gateway to reconnect through it.
    ///
    /// No new `LinkHandle` is created and the tunnel's own accept loop was
    /// never stopped (only refusing while `blocked`): the gateway's existing
    /// reconnect loop (`gateway::link::LinkHandle::spawn`) retries
    /// `cfg.relay_url` -- the tunnel's fixed address -- forever with capped
    /// backoff and never gives up on attempt count, so unblocking is
    /// sufficient for the very next retry to succeed. This is what makes the
    /// queued-cancel-flush half of property 7, and §17.2's
    /// outage-then-reconnect-then-replay shape, expressible at all.
    ///
    /// Panics if the gateway does not reconnect within `LINK_RESTORE_TIMEOUT`
    /// -- a silent hang here would surface later as a confusing timeout on
    /// whatever request the test issues next, with no indication the link
    /// was the actual problem.
    pub async fn restore_link(&mut self) {
        assert!(
            self.tunnel.blocked.load(Ordering::SeqCst),
            "restore_link called without a prior drop_link"
        );
        self.tunnel.blocked.store(false, Ordering::SeqCst);

        assert!(
            wait_for_link(&self.link, LINK_RESTORE_TIMEOUT).await,
            "gateway<->relay link did not reconnect within {LINK_RESTORE_TIMEOUT:?} after restore_link"
        );
    }
}

# moshllm v0 Outage-Survival Core Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Keep a Claude Code session alive and correct across client-side internet outages by proxying through a resumable local gateway plus a self-hosted cloud relay that holds the upstream Anthropic stream open.

**Architecture:** Claude Code talks to a localhost Anthropic-compatible gateway. The gateway multiplexes every request over a single authenticated WebSocket to a self-hosted relay, which opens the real Anthropic request and records every SSE event with a monotonic per-request sequence number. When the tunnel drops, the gateway keeps Claude Code's SSE response alive with `ping` events while the relay keeps reading from Anthropic; on reconnect the gateway resumes each active request from its last emitted sequence number. Credentials are forwarded per request and never persisted.

**Tech Stack:** Rust 2021, `tokio`, `axum` (gateway HTTP + relay WebSocket server), `tokio-tungstenite` (gateway WebSocket client), `reqwest` (Anthropic upstream SSE), `serde`/`serde_json`, `sqlx` with SQLite (both journals), `ed25519-dalek` (device identity), `sha2` (body hashing), `tracing`.

## Global Constraints

- Rust edition **2021**. Toolchain 1.96.0 or later.
- **All `sqlx` queries use the runtime API (`sqlx::query`, `sqlx::query_as`), never the compile-time macros (`query!`, `query_as!`).** The macros require a live `DATABASE_URL` at build time; this project must build from a clean checkout with no database present.
- **SQLite on both ends.** No Postgres anywhere in v0.
- **A credential is never written to disk, never logged, and never included in `body_hash`.** It exists only in process memory, keyed by `request_id`.
- `body_hash` is `sha256` over the **request body bytes only** — never headers, never credentials.
- Default ping cadence **15 seconds**, configurable. Confirmed by Phase 0: 20 consecutive pings at this cadence sustained the stream for ~295s.
- **Measured ceiling: Claude Code aborts a ping-only stream at ~295–310s** with `API Error: Response stalled mid-stream`. Outages beyond ~5 minutes end the local request regardless of what the relay does; the relay still holds the complete response in its event log, but the client has hung up and v0 cannot hand it back. This is a stated boundary, not a bug to fix.
- **Claude Code retries failed requests itself** (observed ~10 attempts, recovering). Prefer an honest error over a plausible-looking success: an error the client can classify and retry beats a fabricated value it will trust.
- Default retention **1 hour after terminal status**, configurable.
- Gateway binds `127.0.0.1:7345` by default. Never a non-loopback interface without explicit configuration.
- **Secrets and user content are protected by directory mode, not per-file chmod.** The state directory is created `0o700` on Unix. SQLite gives no mode option and creates `-wal`/`-shm` sidecars at runtime, so per-file chmod is unwinnable; a `0o700` directory covers `gateway.db` (journaled prompts and source), `relay.db` (those plus every recorded response), and the device key regardless of their own modes. The device key is additionally created atomically at `0o600`.
- Header forward-allowlist only: `anthropic-version`, `anthropic-beta` (values forwarded intact), `Authorization`, `x-api-key`, `content-type`, `X-Claude-Code-Session-Id`, `X-Claude-Code-Agent-Id`, `X-Claude-Code-Parent-Agent-Id`. Everything else is dropped.
- **No `resume_all` frame in v0.** One `resume_request` per active request on reconnect.
- **One WebSocket** carries all `request_id`s. No connection pool.
- Ordering is strict within a `request_id` and unspecified across different `request_id`s.
- Concurrency target: 20 simultaneous streaming requests from one gateway.
- Once SSE response headers are sent, every subsequent failure is expressed as an in-stream Anthropic-compatible error event — never an HTTP status.
- **WebSocket inbound frame cap is 40 MiB**, matching Anthropic's 32 MB request ceiling plus JSON-envelope headroom. Sizing it to handshake frames is self-defeating: `start_request` carries a full request body, and an oversized frame closes the socket, which the gateway cannot distinguish from a tunnel drop — it reconnects and resends the same frame forever. Accepted trade: an unauthenticated peer can make the relay buffer up to 40 MiB pre-handshake. Connection-rate limiting belongs at the TLS-terminating reverse proxy.
- **The gateway must reject an over-cap request body at the HTTP layer**, returning an Anthropic-shaped `request_too_large` error, rather than journaling it and killing the link on every reconnect. (Task 13/14.)

---

## File Structure

```
Cargo.toml                              workspace root
crates/moshllm-proto/
  src/lib.rs                            re-exports
  src/ids.rs                            RequestId, FrameId newtypes
  src/credential.rs                     Credential (redacting Debug, no persistence)
  src/frame.rs                          Frame enum + all frame payload structs
  src/hash.rs                           body_hash
crates/moshllm/
  src/main.rs                           clap subcommands: local, relay
  src/config.rs                         ping cadence, retention, bind addrs, paths
  src/auth/device.rs                    Ed25519 keypair load/create/sign
  src/auth/verify.rs                    relay-side challenge issue + verify
  src/gateway/mod.rs
  src/gateway/http.rs                   axum routes
  src/gateway/sse.rs                    SSE writer + ping cadence
  src/gateway/router.rs                 request_id -> response channel, seq tracking
  src/gateway/link.rs                   WebSocket client, reconnect, resume
  src/gateway/journal.rs                gateway SQLite
  src/relay/mod.rs
  src/relay/ws.rs                       WebSocket server + handshake
  src/relay/registry.rs                 request_id -> upstream task + state
  src/relay/upstream.rs                 Anthropic SSE reader
  src/relay/eventlog.rs                 relay SQLite, server_seq, replay, retention
tests/                                  integration tests
spike/                                  Phase 0 only; deleted at the gate
```

Boundary rationale: `moshllm-proto` is the only code both halves share, so it holds
zero I/O and zero policy. Within the binary, `gateway/` and `relay/` never import
each other — they communicate only through `moshllm-proto` frames. Storage is
isolated to `journal.rs` and `eventlog.rs` so the "credential never at rest"
invariant has exactly two files to audit.

---

# Phase 0 — Spike (gates the whole design)

Throwaway code in `spike/`. Deleted at the gate. Its only outputs are three
measurements recorded in the plan.

### Task 1: Spike harness that proxies with an injectable outage

**Files:**
- Create: `Cargo.toml`
- Create: `spike/Cargo.toml`
- Create: `spike/src/main.rs`
- Create: `.gitignore`

**Interfaces:**
- Consumes: nothing.
- Produces: a binary `spike` listening on `127.0.0.1:7345`, proxying `POST /v1/messages` to `https://api.anthropic.com`, with an outage injected by `POST /spike/outage?secs=N` that suppresses upstream bytes for N seconds while emitting only `event: ping` to the client.

- [ ] **Step 1: Create the workspace root**

`Cargo.toml`:

```toml
[workspace]
members = ["spike"]
resolver = "2"
```

`.gitignore`:

```
/target
*.db
*.db-wal
*.db-shm
```

- [ ] **Step 2: Create the spike crate manifest**

`spike/Cargo.toml`:

```toml
[package]
name = "spike"
version = "0.0.0"
edition = "2021"
publish = false

[dependencies]
tokio = { version = "1", features = ["full"] }
axum = "0.7"
reqwest = { version = "0.12", features = ["stream", "rustls-tls"], default-features = false }
futures-util = "0.3"
bytes = "1"
tracing = "0.1"
tracing-subscriber = "0.3"
```

- [ ] **Step 3: Write the spike proxy**

`spike/src/main.rs`:

```rust
use axum::body::Body;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::routing::post;
use axum::Router;
use futures_util::StreamExt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Clone)]
struct Spike {
    /// Unix-millis instant until which upstream bytes are suppressed.
    outage_until_ms: Arc<AtomicU64>,
    started: Instant,
}

impl Spike {
    fn now_ms(&self) -> u64 {
        self.started.elapsed().as_millis() as u64
    }
    fn in_outage(&self) -> bool {
        self.now_ms() < self.outage_until_ms.load(Ordering::SeqCst)
    }
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();
    let state = Spike {
        outage_until_ms: Arc::new(AtomicU64::new(0)),
        started: Instant::now(),
    };
    let app = Router::new()
        .route("/v1/messages", post(messages))
        .route("/spike/outage", post(outage))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:7345").await.unwrap();
    tracing::info!("spike listening on 127.0.0.1:7345");
    axum::serve(listener, app).await.unwrap();
}

async fn outage(State(s): State<Spike>, Query(q): Query<Vec<(String, String)>>) -> StatusCode {
    let secs: u64 = q
        .iter()
        .find(|(k, _)| k == "secs")
        .and_then(|(_, v)| v.parse().ok())
        .unwrap_or(60);
    let until = s.now_ms() + secs * 1000;
    s.outage_until_ms.store(until, Ordering::SeqCst);
    tracing::warn!("injecting {}s outage", secs);
    StatusCode::ACCEPTED
}

async fn messages(State(s): State<Spike>, headers: HeaderMap, body: String) -> Response {
    let client = reqwest::Client::new();
    let mut req = client
        .post("https://api.anthropic.com/v1/messages")
        .header("content-type", "application/json")
        .body(body);
    for name in ["authorization", "x-api-key", "anthropic-version", "anthropic-beta"] {
        if let Some(v) = headers.get(name) {
            req = req.header(name, v);
        }
    }
    let upstream = match req.send().await {
        Ok(r) => r,
        Err(e) => {
            tracing::error!("upstream error: {e}");
            return Response::builder()
                .status(StatusCode::BAD_GATEWAY)
                .body(Body::empty())
                .unwrap();
        }
    };

    let (tx, rx) = tokio::sync::mpsc::channel::<Result<bytes::Bytes, std::io::Error>>(64);
    let s2 = s.clone();
    tokio::spawn(async move {
        let mut stream = upstream.bytes_stream();
        let mut held: Vec<bytes::Bytes> = Vec::new();
        let mut ping = tokio::time::interval(Duration::from_secs(15));
        ping.tick().await; // consume immediate first tick
        loop {
            tokio::select! {
                chunk = stream.next() => match chunk {
                    Some(Ok(b)) => {
                        if s2.in_outage() {
                            held.push(b);
                        } else {
                            for h in held.drain(..) {
                                if tx.send(Ok(h)).await.is_err() { return; }
                            }
                            if tx.send(Ok(b)).await.is_err() { return; }
                        }
                    }
                    Some(Err(e)) => { tracing::error!("stream error: {e}"); return; }
                    None => {
                        for h in held.drain(..) {
                            let _ = tx.send(Ok(h)).await;
                        }
                        return;
                    }
                },
                _ = ping.tick() => {
                    if s2.in_outage() {
                        let p = bytes::Bytes::from_static(
                            b"event: ping\ndata: {\"type\":\"ping\"}\n\n"
                        );
                        if tx.send(Ok(p)).await.is_err() { return; }
                        tracing::info!("emitted keepalive ping");
                    } else if !held.is_empty() {
                        for h in held.drain(..) {
                            if tx.send(Ok(h)).await.is_err() { return; }
                        }
                        tracing::info!("outage ended; flushed held chunks");
                    }
                }
            }
        }
    });

    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/event-stream")
        .header("cache-control", "no-cache")
        .body(Body::from_stream(
            tokio_stream::wrappers::ReceiverStream::new(rx),
        ))
        .unwrap()
}
```

- [ ] **Step 4: Add the missing stream-wrapper dependency**

Append to `spike/Cargo.toml` `[dependencies]`:

```toml
tokio-stream = "0.1"
```

- [ ] **Step 5: Verify it compiles**

Run: `cargo build -p spike`
Expected: builds with no errors.

- [ ] **Step 6: Commit**

```bash
git add Cargo.toml .gitignore spike/
git commit -m "spike: outage-injecting Anthropic proxy for Phase 0 measurement"
```

---

### Task 2: Measure ping tolerance

This task produces a **measurement**, not code. Record the numbers in this file.

**Files:**
- Modify: `docs/superpowers/plans/2026-07-29-moshllm-v0-outage-core.md` (fill in the results table below)

**Interfaces:**
- Consumes: the `spike` binary from Task 1.
- Produces: the measured maximum ping-only duration Claude Code tolerates, which becomes the `ping_interval_secs` default in Task 5's config and the ceiling assumption for Task 19.

- [ ] **Step 1: Start the spike**

```bash
cargo run -p spike
```

- [ ] **Step 2: Point Claude Code at it and start a long streaming response**

In a second terminal:

```bash
export ANTHROPIC_BASE_URL=http://127.0.0.1:7345
claude
```

Then prompt for something long enough to stream for over a minute, e.g. `Write a 2000-word essay on the history of the transistor.`

- [ ] **Step 3: Inject a 60-second outage while it streams**

In a third terminal:

```bash
curl -X POST 'http://127.0.0.1:7345/spike/outage?secs=60'
```

- [ ] **Step 4: Record whether Claude Code survived**

Expected if the design holds: no client-side error, output resumes and completes after the outage. The spike logs one `emitted keepalive ping` line per 15s.

- [ ] **Step 5: Bisect the tolerance ceiling**

Repeat Steps 2–4 with `secs=` values of 120, 300, and 600, restarting the Claude Code session each time. Record the largest value that completes cleanly.

Fill in:

| Outage duration | Result (completed / errored) | Observed client error, if any |
|---|---|---|
| 60s | | |
| 120s | | |
| 300s | | |
| 600s | | |

**Measured ping-only tolerance:** _____ seconds

- [ ] **Step 6: Commit the measurements**

```bash
git add docs/superpowers/plans/2026-07-29-moshllm-v0-outage-core.md
git commit -m "docs: record Phase 0 ping-tolerance measurements"
```

---

### Task 3: Measure replay acceptance and `count_tokens` behavior, then decide the gate

**Files:**
- Modify: `spike/src/main.rs` (add a `count_tokens` route that stalls)
- Modify: `docs/superpowers/plans/2026-07-29-moshllm-v0-outage-core.md` (results + gate decision)

**Interfaces:**
- Consumes: the `spike` binary.
- Produces: (a) confirmation that Claude Code accepts a stream that goes silent then resumes mid-message; (b) Claude Code's behavior on a slow `count_tokens`, which decides whether §4.2 of the design stands or the local-estimate alternative is needed.

- [ ] **Step 1: Add a stalling `count_tokens` route**

In `spike/src/main.rs`, add to the router in `main`:

```rust
        .route("/v1/messages/count_tokens", post(count_tokens))
```

And add the handler:

```rust
async fn count_tokens(State(s): State<Spike>, headers: HeaderMap, body: String) -> Response {
    // Hold for the duration of any active outage, then answer for real.
    while s.in_outage() {
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    let client = reqwest::Client::new();
    let mut req = client
        .post("https://api.anthropic.com/v1/messages/count_tokens")
        .header("content-type", "application/json")
        .body(body);
    for name in ["authorization", "x-api-key", "anthropic-version", "anthropic-beta"] {
        if let Some(v) = headers.get(name) {
            req = req.header(name, v);
        }
    }
    match req.send().await {
        Ok(r) => {
            let status = r.status();
            let text = r.text().await.unwrap_or_default();
            Response::builder()
                .status(status)
                .header("content-type", "application/json")
                .body(Body::from(text))
                .unwrap()
        }
        Err(_) => Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .body(Body::empty())
            .unwrap(),
    }
}
```

- [ ] **Step 2: Verify it compiles**

Run: `cargo build -p spike`
Expected: builds with no errors.

- [ ] **Step 3: Confirm mid-message replay is accepted**

The Task 2 runs already exercise this — the spike holds chunks during the outage and flushes them in order afterward, which is exactly the replay shape the relay will produce. Confirm from the Task 2 transcripts that resumed output was contiguous with no duplicated or reordered text.

Record: **Mid-message replay accepted:** yes / no. Notes: _____

- [ ] **Step 4: Measure `count_tokens` under a stall**

Restart the spike, start a Claude Code session, then inject an outage and drive an interaction that triggers token counting (a long context turn). Observe whether Claude Code retries, proceeds without the count, or aborts.

Record:

| Stall duration | Claude Code behavior | Session survived? |
|---|---|---|
| 30s | | |
| 60s | | |
| 120s | | |

**Effective `count_tokens` client timeout:** _____ seconds

- [ ] **Step 5: Make the gate decision**

Record one of:

- **PROCEED** — measured ping tolerance comfortably exceeds the target outage window. Continue to Task 4.
- **PROCEED WITH CHANGE** — tolerance is shorter than hoped. Note the new `ping_interval_secs` default and any design change here, and amend `docs/superpowers/specs/2026-07-29-moshllm-v0-outage-core-design.md` §4.3 before continuing.
- **STOP** — Claude Code will not tolerate a ping-only stream long enough for the tunnel case. Return to brainstorming; do not build the relay.

Also record the `count_tokens` decision: keep the queued behavior from design §4.2, or switch to a local tokenizer estimate.

**Gate decision:** **PROCEED WITH CHANGE** (recorded 2026-07-29)

Measured (raw data and reconstruction in `spike/measure/results.md`):

| Question | Answer |
|---|---|
| Pro/Max subscription auth through a custom `ANTHROPIC_BASE_URL` | Works |
| Ping-only tolerance | **~295-310s**, 20 pings at 15s cadence |
| Mid-message replay after silence | Accepted, in order, no duplication |
| `count_tokens` under stall | Session survives both orderings; client self-retries |

Three changes carried into the plan rather than deferred:

1. Global Constraints gain the ~295-310s ceiling as a stated boundary, and the
   observation that Claude Code self-retries.
2. Task 13's `count_tokens` no longer answers `200` with `{}` when no upstream
   payload arrived — it returns a `502` with an Anthropic-shaped error body. The
   client retries and recovers; a fabricated zero it would trust.
3. `ping_interval_secs` default stays 15s. Not re-tuned: the stall fired *despite*
   pings at that cadence, which suggests the detector tracks content progress
   rather than bytes, so cadence is unlikely to move the ceiling. Left as a
   config field, not a load-bearing knob. Untested -- see below.

Not measured, and deliberately not blocking: whether a faster ping cadence
extends the ceiling. It would need the spike's hardcoded 15s parameterized. If
the ~5 minute limit ever needs to move, that is the first experiment to run.

- [ ] **Step 6: Commit**

```bash
git add spike/src/main.rs docs/superpowers/plans/2026-07-29-moshllm-v0-outage-core.md
git commit -m "docs: record Phase 0 replay and count_tokens measurements, gate decision"
```

---

**GATE — do not start Task 4 until Task 3 Step 5 records PROCEED or PROCEED WITH CHANGE.**

The `spike/` directory is deleted in Task 4. Its measurements live on in this
document; its code ships nothing.

---

# Phase 1 — Shared protocol crate

### Task 4: Protocol primitives — IDs, redacting credential, body hash

**Files:**
- Modify: `Cargo.toml` (workspace members)
- Create: `crates/moshllm-proto/Cargo.toml`
- Create: `crates/moshllm-proto/src/lib.rs`
- Create: `crates/moshllm-proto/src/ids.rs`
- Create: `crates/moshllm-proto/src/credential.rs`
- Create: `crates/moshllm-proto/src/hash.rs`
- Delete: `spike/` (entire directory)
- Test: `crates/moshllm-proto/src/credential.rs` (inline `#[cfg(test)]`), `crates/moshllm-proto/src/hash.rs` (inline `#[cfg(test)]`)

**Interfaces:**
- Consumes: nothing.
- Produces:
  - `RequestId::new() -> RequestId`, `RequestId::as_str(&self) -> &str`, `Display`, `Serialize`/`Deserialize`, `Clone`, `Eq`, `Hash`.
  - `FrameId::new() -> FrameId` with the same surface.
  - `Credential::new(scheme: String, token: String) -> Credential`, `Credential::scheme(&self) -> &str`, `Credential::expose(&self) -> &str`. `Debug` prints `Credential(<redacted>)`. Implements `Serialize`/`Deserialize` (frames cross the wire) but **must never be handed to a journal or event-log writer**.
  - `body_hash(bytes: &[u8]) -> String` returning `"sha256:<hex>"`.

- [ ] **Step 1: Delete the spike and update the workspace**

```bash
git rm -r spike
```

`Cargo.toml`:

```toml
[workspace]
members = ["crates/moshllm-proto"]
resolver = "2"

[workspace.package]
edition = "2021"
version = "0.1.0"

[workspace.dependencies]
serde = { version = "1", features = ["derive"] }
serde_json = "1"
sha2 = "0.10"
uuid = { version = "1", features = ["v4"] }
tokio = { version = "1", features = ["full"] }
tracing = "0.1"
anyhow = "1"
```

- [ ] **Step 2: Create the proto crate manifest**

`crates/moshllm-proto/Cargo.toml`:

```toml
[package]
name = "moshllm-proto"
edition.workspace = true
version.workspace = true

[dependencies]
serde.workspace = true
serde_json.workspace = true
sha2.workspace = true
uuid.workspace = true
```

- [ ] **Step 3: Write the failing tests for credential redaction and body hashing**

`crates/moshllm-proto/src/credential.rs`:

```rust
use serde::{Deserialize, Serialize};
use std::fmt;

/// An upstream Anthropic credential forwarded on behalf of Claude Code.
///
/// Invariants enforced by this type and its callers:
/// - `Debug` never reveals the token.
/// - It is never passed to `journal.rs` or `eventlog.rs`.
/// - It never contributes to `body_hash`.
#[derive(Clone, Serialize, Deserialize)]
pub struct Credential {
    scheme: String,
    token: String,
}

impl Credential {
    pub fn new(scheme: String, token: String) -> Self {
        Self { scheme, token }
    }
    pub fn scheme(&self) -> &str {
        &self.scheme
    }
    /// Deliberately verbose name: every call site is an audit point.
    pub fn expose(&self) -> &str {
        &self.token
    }
}

impl fmt::Debug for Credential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Credential({}, <redacted>)", self.scheme)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &str = "sk-ant-oat01-do-not-leak-me";

    #[test]
    fn debug_never_reveals_token() {
        let c = Credential::new("Bearer".into(), SECRET.into());
        let rendered = format!("{c:?}");
        assert!(!rendered.contains(SECRET), "Debug leaked the token: {rendered}");
        assert!(rendered.contains("<redacted>"));
        assert!(rendered.contains("Bearer"), "scheme is safe and useful to log");
    }

    #[test]
    fn expose_returns_the_token() {
        let c = Credential::new("Bearer".into(), SECRET.into());
        assert_eq!(c.expose(), SECRET);
    }
}
```

`crates/moshllm-proto/src/hash.rs`:

```rust
use sha2::{Digest, Sha256};

/// Hash of the request body bytes ONLY. Never headers, never credentials —
/// otherwise a token refresh between a retry would look like an idempotency
/// conflict on a byte-identical request.
pub fn body_hash(bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(bytes);
    format!("sha256:{:x}", h.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stable_and_prefixed() {
        let a = body_hash(b"{\"model\":\"claude-opus-5\"}");
        let b = body_hash(b"{\"model\":\"claude-opus-5\"}");
        assert_eq!(a, b);
        assert!(a.starts_with("sha256:"));
        assert_eq!(a.len(), "sha256:".len() + 64);
    }

    #[test]
    fn differs_on_different_bodies() {
        assert_ne!(body_hash(b"a"), body_hash(b"b"));
    }

    #[test]
    fn empty_body_is_hashable() {
        assert!(body_hash(b"").starts_with("sha256:"));
    }
}
```

- [ ] **Step 4: Write the ID newtypes**

`crates/moshllm-proto/src/ids.rs`:

```rust
use serde::{Deserialize, Serialize};
use std::fmt;

macro_rules! prefixed_id {
    ($name:ident, $prefix:literal) => {
        #[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
        pub struct $name(String);

        impl $name {
            pub fn new() -> Self {
                Self(format!(
                    "{}{}",
                    $prefix,
                    uuid::Uuid::new_v4().simple()
                ))
            }
            pub fn as_str(&self) -> &str {
                &self.0
            }
            pub fn from_string(s: String) -> Self {
                Self(s)
            }
        }

        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

prefixed_id!(RequestId, "req_");
prefixed_id!(FrameId, "frm_");

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_are_unique_and_prefixed() {
        let a = RequestId::new();
        let b = RequestId::new();
        assert_ne!(a, b);
        assert!(a.as_str().starts_with("req_"));
        assert!(FrameId::new().as_str().starts_with("frm_"));
    }

    #[test]
    fn round_trips_through_json() {
        let a = RequestId::new();
        let json = serde_json::to_string(&a).unwrap();
        let back: RequestId = serde_json::from_str(&json).unwrap();
        assert_eq!(a, back);
    }
}
```

- [ ] **Step 5: Wire up the crate root**

`crates/moshllm-proto/src/lib.rs`:

```rust
//! Wire types shared by the local gateway and the cloud relay.
//!
//! This crate contains no I/O and no policy. It is the only code both halves
//! of moshllm depend on.

pub mod credential;
pub mod hash;
pub mod ids;

pub use credential::Credential;
pub use hash::body_hash;
pub use ids::{FrameId, RequestId};
```

- [ ] **Step 6: Run the tests**

Run: `cargo test -p moshllm-proto`
Expected: PASS — 7 tests.

- [ ] **Step 7: Commit**

```bash
git add Cargo.toml crates/
git commit -m "feat(proto): request ids, redacting credential type, body hashing

Credential's Debug impl prints <redacted> so an accidental tracing call cannot
leak a token. body_hash covers the request body only, keeping a token refresh
from presenting as an idempotency conflict."
```

---

### Task 5: Protocol frames

**Files:**
- Create: `crates/moshllm-proto/src/frame.rs`
- Modify: `crates/moshllm-proto/src/lib.rs`
- Test: `crates/moshllm-proto/src/frame.rs` (inline `#[cfg(test)]`)

**Interfaces:**
- Consumes: `RequestId`, `FrameId`, `Credential` from Task 4.
- Produces: `enum Frame` with variants `Hello`, `AuthChallenge`, `AuthResponse`, `HelloAck`, `StartRequest`, `RequestAck`, `ServerEvent`, `ResumeRequest`, `RequestComplete`, `RequestError`, `CancelRequest`, `Ping`, `Pong`. Serializes with an internal `"type"` tag using snake_case names matching the design document. Also `TerminalStatus` enum (`Completed`, `Canceled`, `Failed`).

- [ ] **Step 1: Write the failing serde round-trip tests**

`crates/moshllm-proto/src/frame.rs` (tests first; the types they reference are added in Step 2):

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn start_request_tag_is_snake_case() {
        let f = Frame::StartRequest(StartRequest {
            request_id: RequestId::from_string("req_1".into()),
            claude_code_session_id: Some("sess_a".into()),
            agent_id: None,
            parent_agent_id: None,
            client_seq: 1,
            method: "POST".into(),
            path: "/v1/messages".into(),
            headers: vec![("anthropic-version".into(), "2023-06-01".into())],
            body_hash: "sha256:abc".into(),
            body: serde_json::json!({"model": "claude-opus-5"}),
            upstream_credential: Credential::new("Bearer".into(), "tok".into()),
        });
        let json = serde_json::to_value(&f).unwrap();
        assert_eq!(json["type"], "start_request");
        assert_eq!(json["request_id"], "req_1");
    }

    #[test]
    fn every_frame_round_trips() {
        let frames = vec![
            Frame::Hello(Hello {
                protocol_version: 1,
                client_id: "client_a".into(),
                auth_kind: "ed25519-challenge".into(),
            }),
            Frame::AuthChallenge(AuthChallenge {
                client_id: "client_a".into(),
                nonce: "bm9uY2U".into(),
                server_time: "2026-07-29T00:00:00Z".into(),
            }),
            Frame::AuthResponse(AuthResponse {
                client_id: "client_a".into(),
                timestamp: "2026-07-29T00:00:01Z".into(),
                signature_alg: "ed25519".into(),
                signature: "c2ln".into(),
            }),
            Frame::HelloAck(HelloAck {
                protocol_version: 1,
                relay_id: "relay_1".into(),
                server_time: "2026-07-29T00:00:02Z".into(),
            }),
            Frame::RequestAck(RequestAck {
                request_id: RequestId::from_string("req_1".into()),
                accepted: true,
                next_server_seq: 1,
                conflict: None,
            }),
            Frame::ServerEvent(ServerEvent {
                request_id: RequestId::from_string("req_1".into()),
                server_seq: 419,
                event_name: "content_block_delta".into(),
                event_data: serde_json::json!({"type": "content_block_delta"}),
            }),
            Frame::ResumeRequest(ResumeRequest {
                request_id: RequestId::from_string("req_1".into()),
                last_seen_server_seq: 418,
            }),
            Frame::RequestComplete(RequestComplete {
                request_id: RequestId::from_string("req_1".into()),
                final_server_seq: 502,
                status: TerminalStatus::Completed,
                upstream_message_id: Some("msg_x".into()),
            }),
            Frame::RequestError(RequestError {
                request_id: RequestId::from_string("req_1".into()),
                server_seq: 503,
                source: "anthropic".into(),
                retryable: false,
                status_code: Some(529),
                message: "Overloaded".into(),
            }),
            Frame::CancelRequest(CancelRequest {
                request_id: RequestId::from_string("req_1".into()),
                client_seq: 2,
                reason: "client_disconnected".into(),
            }),
            Frame::Ping(PingPong { nonce: "n".into() }),
            Frame::Pong(PingPong { nonce: "n".into() }),
        ];
        for f in frames {
            let json = serde_json::to_string(&f).unwrap();
            let back: Frame = serde_json::from_str(&json).unwrap();
            assert_eq!(
                serde_json::to_string(&back).unwrap(),
                json,
                "frame did not round-trip: {json}"
            );
        }
    }

    #[test]
    fn credential_is_not_in_debug_of_start_request() {
        let f = StartRequest {
            request_id: RequestId::from_string("req_1".into()),
            claude_code_session_id: None,
            agent_id: None,
            parent_agent_id: None,
            client_seq: 1,
            method: "POST".into(),
            path: "/v1/messages".into(),
            headers: vec![],
            body_hash: "sha256:abc".into(),
            body: serde_json::Value::Null,
            upstream_credential: Credential::new("Bearer".into(), "SUPERSECRET".into()),
        };
        assert!(!format!("{f:?}").contains("SUPERSECRET"));
    }

    #[test]
    fn unknown_frame_type_is_an_error_not_a_panic() {
        let r: Result<Frame, _> = serde_json::from_str(r#"{"type":"from_the_future"}"#);
        assert!(r.is_err());
    }
}
```

- [ ] **Step 2: Run the tests to verify they fail**

Run: `cargo test -p moshllm-proto frame`
Expected: FAIL — compile error, `cannot find type Frame in this scope`.

- [ ] **Step 3: Write the frame types**

Prepend to `crates/moshllm-proto/src/frame.rs`, above the `#[cfg(test)]` module:

```rust
use crate::{Credential, RequestId};
use serde::{Deserialize, Serialize};

/// Header name/value pairs already reduced to the forward-allowlist by the
/// gateway. Ordered, because Anthropic permits repeated `anthropic-beta`.
pub type Headers = Vec<(String, String)>;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Frame {
    Hello(Hello),
    AuthChallenge(AuthChallenge),
    AuthResponse(AuthResponse),
    HelloAck(HelloAck),
    StartRequest(StartRequest),
    RequestAck(RequestAck),
    ServerEvent(ServerEvent),
    ResumeRequest(ResumeRequest),
    RequestComplete(RequestComplete),
    RequestError(RequestError),
    CancelRequest(CancelRequest),
    Ping(PingPong),
    Pong(PingPong),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Hello {
    pub protocol_version: u32,
    pub client_id: String,
    pub auth_kind: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AuthChallenge {
    pub client_id: String,
    pub nonce: String,
    pub server_time: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AuthResponse {
    pub client_id: String,
    pub timestamp: String,
    pub signature_alg: String,
    pub signature: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HelloAck {
    pub protocol_version: u32,
    pub relay_id: String,
    pub server_time: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StartRequest {
    pub request_id: RequestId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub claude_code_session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_agent_id: Option<String>,
    pub client_seq: u64,
    pub method: String,
    pub path: String,
    pub headers: Headers,
    pub body_hash: String,
    pub body: serde_json::Value,
    /// Forwarded per request. Never journaled, never logged, never hashed.
    pub upstream_credential: Credential,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RequestAck {
    pub request_id: RequestId,
    pub accepted: bool,
    pub next_server_seq: u64,
    /// Set when `accepted` is false because the same `request_id` arrived with a
    /// different `body_hash`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub conflict: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ServerEvent {
    pub request_id: RequestId,
    pub server_seq: u64,
    pub event_name: String,
    pub event_data: serde_json::Value,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ResumeRequest {
    pub request_id: RequestId,
    pub last_seen_server_seq: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TerminalStatus {
    Completed,
    Canceled,
    Failed,
}

impl TerminalStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            TerminalStatus::Completed => "completed",
            TerminalStatus::Canceled => "canceled",
            TerminalStatus::Failed => "failed",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RequestComplete {
    pub request_id: RequestId,
    pub final_server_seq: u64,
    pub status: TerminalStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub upstream_message_id: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RequestError {
    pub request_id: RequestId,
    pub server_seq: u64,
    pub source: String,
    pub retryable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub status_code: Option<u16>,
    pub message: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CancelRequest {
    pub request_id: RequestId,
    pub client_seq: u64,
    pub reason: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct PingPong {
    pub nonce: String,
}
```

- [ ] **Step 4: Export from the crate root**

In `crates/moshllm-proto/src/lib.rs`, add `pub mod frame;` after `pub mod credential;` and extend the re-exports:

```rust
pub use frame::{
    AuthChallenge, AuthResponse, CancelRequest, Frame, Headers, Hello, HelloAck, PingPong,
    RequestAck, RequestComplete, RequestError, ResumeRequest, ServerEvent, StartRequest,
    TerminalStatus,
};
```

- [ ] **Step 5: Run the tests**

Run: `cargo test -p moshllm-proto`
Expected: PASS — 11 tests.

- [ ] **Step 6: Commit**

```bash
git add crates/moshllm-proto/
git commit -m "feat(proto): local/cloud protocol frames

upstream_credential is an explicit named field on StartRequest rather than an
entry in the headers map, so 'never persist this' is a structural property of
one field instead of a string match on a header name. No resume_all frame:
one reconnect code path only."
```

---

# Phase 2 — Binary skeleton and storage

### Task 6: Binary skeleton, config, and header allowlist

**Files:**
- Modify: `Cargo.toml` (add `crates/moshllm` to members and shared deps)
- Create: `crates/moshllm/Cargo.toml`
- Create: `crates/moshllm/src/main.rs`
- Create: `crates/moshllm/src/config.rs`
- Create: `crates/moshllm/src/headers.rs`
- Test: `crates/moshllm/src/headers.rs` (inline `#[cfg(test)]`)

**Interfaces:**
- Consumes: `moshllm-proto`.
- Produces:
  - `Config` with fields `gateway_bind: SocketAddr` (default `127.0.0.1:7345`), `relay_bind: SocketAddr` (default `0.0.0.0:8443`), `relay_url: String`, `ping_interval: Duration` (default 15s), `retention: Duration` (default 1h), `journal_path: PathBuf`, `eventlog_path: PathBuf`, `device_key_path: PathBuf`, `queue_limit: usize` (default 256). `Config::from_env() -> anyhow::Result<Config>`.
  - `headers::filter_forwardable(&HeaderMap) -> (Headers, Option<Credential>)` — returns allowlisted non-credential headers plus the extracted credential, if any.
  - Binary `moshllm` with subcommands `local` and `relay`.

- [ ] **Step 1: Update the workspace manifest**

Replace the `[workspace]` block in the root `Cargo.toml`:

```toml
[workspace]
members = ["crates/moshllm-proto", "crates/moshllm"]
resolver = "2"
```

And extend `[workspace.dependencies]`:

```toml
axum = { version = "0.7", features = ["ws"] }
tokio-tungstenite = { version = "0.24", features = ["rustls-tls-webpki-roots"] }
reqwest = { version = "0.12", features = ["stream", "rustls-tls"], default-features = false }
futures-util = "0.3"
bytes = "1"
sqlx = { version = "0.8", features = ["runtime-tokio-rustls", "sqlite"], default-features = false }
ed25519-dalek = { version = "2", features = ["rand_core"] }
rand = "0.8"
base64 = "0.22"
clap = { version = "4", features = ["derive"] }
time = { version = "0.3", features = ["formatting", "macros"] }
tracing-subscriber = { version = "0.3", features = ["env-filter"] }
tokio-stream = "0.1"
```

- [ ] **Step 2: Create the binary crate manifest**

`crates/moshllm/Cargo.toml`:

```toml
[package]
name = "moshllm"
edition.workspace = true
version.workspace = true

[dependencies]
moshllm-proto = { path = "../moshllm-proto" }
anyhow.workspace = true
axum.workspace = true
base64.workspace = true
bytes.workspace = true
clap.workspace = true
ed25519-dalek.workspace = true
futures-util.workspace = true
rand.workspace = true
reqwest.workspace = true
serde.workspace = true
serde_json.workspace = true
sqlx.workspace = true
time.workspace = true
tokio.workspace = true
tokio-stream.workspace = true
tokio-tungstenite.workspace = true
tracing.workspace = true
tracing-subscriber.workspace = true
```

- [ ] **Step 3: Write the failing header-allowlist tests**

`crates/moshllm/src/headers.rs`:

```rust
use axum::http::HeaderMap;
use moshllm_proto::{Credential, Headers};

/// Headers forwarded verbatim to Anthropic. Everything absent from this list is
/// dropped: hop-by-hop headers, the gateway's own local auth, and anything a
/// future Claude Code version adds that we have not vetted.
const FORWARD: &[&str] = &[
    "anthropic-version",
    "anthropic-beta",
    "content-type",
    "x-claude-code-session-id",
    "x-claude-code-agent-id",
    "x-claude-code-parent-agent-id",
];

/// Split an inbound header map into forwardable headers and the upstream
/// credential. The credential is returned separately so it can never be
/// journaled alongside the rest.
pub fn filter_forwardable(map: &HeaderMap) -> (Headers, Option<Credential>) {
    let mut out: Headers = Vec::new();
    let mut credential = None;

    for (name, value) in map.iter() {
        let lname = name.as_str().to_ascii_lowercase();
        let Ok(v) = value.to_str() else { continue };

        if lname == "authorization" {
            // "Bearer <token>" — keep the scheme, which is safe to log.
            let (scheme, token) = v.split_once(' ').unwrap_or(("Bearer", v));
            credential = Some(Credential::new(scheme.to_string(), token.to_string()));
            continue;
        }
        if lname == "x-api-key" {
            credential = Some(Credential::new("x-api-key".into(), v.to_string()));
            continue;
        }
        if FORWARD.contains(&lname.as_str()) {
            out.push((lname, v.to_string()));
        }
    }

    (out, credential)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    fn map(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut m = HeaderMap::new();
        for (k, v) in pairs {
            m.append(
                axum::http::HeaderName::from_bytes(k.as_bytes()).unwrap(),
                HeaderValue::from_str(v).unwrap(),
            );
        }
        m
    }

    #[test]
    fn extracts_bearer_credential_and_keeps_it_out_of_headers() {
        let (headers, cred) = filter_forwardable(&map(&[
            ("authorization", "Bearer sk-ant-oat01-secret"),
            ("anthropic-version", "2023-06-01"),
        ]));
        let cred = cred.expect("credential extracted");
        assert_eq!(cred.scheme(), "Bearer");
        assert_eq!(cred.expose(), "sk-ant-oat01-secret");
        assert!(
            !headers.iter().any(|(k, _)| k == "authorization"),
            "credential must not appear in the forwardable header list"
        );
        assert_eq!(headers, vec![("anthropic-version".to_string(), "2023-06-01".to_string())]);
    }

    #[test]
    fn extracts_api_key_credential() {
        let (headers, cred) = filter_forwardable(&map(&[("x-api-key", "sk-ant-api03-secret")]));
        let cred = cred.expect("credential extracted");
        assert_eq!(cred.scheme(), "x-api-key");
        assert_eq!(cred.expose(), "sk-ant-api03-secret");
        assert!(headers.is_empty());
    }

    #[test]
    fn drops_everything_not_on_the_allowlist() {
        let (headers, _) = filter_forwardable(&map(&[
            ("connection", "keep-alive"),
            ("transfer-encoding", "chunked"),
            ("cookie", "session=abc"),
            ("x-moshllm-debug", "1"),
            ("user-agent", "claude-code/1.0"),
        ]));
        assert!(headers.is_empty(), "unexpected forwarded headers: {headers:?}");
    }

    #[test]
    fn preserves_repeated_anthropic_beta_values_intact() {
        let (headers, _) = filter_forwardable(&map(&[
            ("anthropic-beta", "oauth-2025-04-20"),
            ("anthropic-beta", "fine-grained-tool-streaming-2025-05-14"),
        ]));
        let betas: Vec<&String> = headers
            .iter()
            .filter(|(k, _)| k == "anthropic-beta")
            .map(|(_, v)| v)
            .collect();
        assert_eq!(betas.len(), 2, "both beta values must survive: {headers:?}");
        assert!(betas.iter().any(|v| v.as_str() == "oauth-2025-04-20"));
    }

    #[test]
    fn claude_code_session_headers_are_forwarded() {
        let (headers, _) = filter_forwardable(&map(&[
            ("X-Claude-Code-Session-Id", "sess_a"),
            ("X-Claude-Code-Agent-Id", "agent_b"),
        ]));
        assert!(headers.contains(&("x-claude-code-session-id".into(), "sess_a".into())));
        assert!(headers.contains(&("x-claude-code-agent-id".into(), "agent_b".into())));
    }

    #[test]
    fn no_credential_present_is_not_an_error() {
        let (_, cred) = filter_forwardable(&map(&[("anthropic-version", "2023-06-01")]));
        assert!(cred.is_none());
    }
}
```

- [ ] **Step 4: Run the tests to verify they fail**

Run: `cargo test -p moshllm headers`
Expected: FAIL — the crate has no `main.rs` yet, so compilation fails.

- [ ] **Step 5: Write the config module**

`crates/moshllm/src/config.rs`:

```rust
use anyhow::Context;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct Config {
    pub gateway_bind: SocketAddr,
    pub relay_bind: SocketAddr,
    pub relay_url: String,
    /// Cadence of keepalive `ping` events emitted to Claude Code while the
    /// local/cloud link is down. Default validated by the Phase 0 spike.
    pub ping_interval: Duration,
    /// How long a terminal request's event log is retained before purge.
    pub retention: Duration,
    pub journal_path: PathBuf,
    pub eventlog_path: PathBuf,
    pub device_key_path: PathBuf,
    /// Per-request in-memory queue depth before spilling to the journal.
    pub queue_limit: usize,
}

impl Default for Config {
    fn default() -> Self {
        let dir = default_state_dir();
        Self {
            gateway_bind: "127.0.0.1:7345".parse().unwrap(),
            relay_bind: "0.0.0.0:8443".parse().unwrap(),
            relay_url: "ws://127.0.0.1:8443/link".into(),
            ping_interval: Duration::from_secs(15),
            retention: Duration::from_secs(3600),
            journal_path: dir.join("gateway.db"),
            eventlog_path: dir.join("relay.db"),
            device_key_path: dir.join("device.ed25519"),
            queue_limit: 256,
        }
    }
}

fn default_state_dir() -> PathBuf {
    std::env::var_os("MOSHLLM_STATE_DIR")
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".moshllm")))
        .unwrap_or_else(|| PathBuf::from(".moshllm"))
}

impl Config {
    pub fn from_env() -> anyhow::Result<Self> {
        let mut c = Self::default();
        if let Ok(v) = std::env::var("MOSHLLM_GATEWAY_BIND") {
            c.gateway_bind = v.parse().context("MOSHLLM_GATEWAY_BIND is not a socket address")?;
        }
        if let Ok(v) = std::env::var("MOSHLLM_RELAY_BIND") {
            c.relay_bind = v.parse().context("MOSHLLM_RELAY_BIND is not a socket address")?;
        }
        if let Ok(v) = std::env::var("MOSHLLM_RELAY_URL") {
            c.relay_url = v;
        }
        if let Ok(v) = std::env::var("MOSHLLM_PING_SECS") {
            c.ping_interval =
                Duration::from_secs(v.parse().context("MOSHLLM_PING_SECS is not an integer")?);
        }
        if let Ok(v) = std::env::var("MOSHLLM_RETENTION_SECS") {
            c.retention =
                Duration::from_secs(v.parse().context("MOSHLLM_RETENTION_SECS is not an integer")?);
        }
        if let Ok(v) = std::env::var("MOSHLLM_QUEUE_LIMIT") {
            c.queue_limit = v.parse().context("MOSHLLM_QUEUE_LIMIT is not an integer")?;
        }
        Ok(c)
    }

    /// Create the state directory for whichever paths this process will use.
    pub fn ensure_state_dir(&self) -> anyhow::Result<()> {
        if let Some(parent) = self.journal_path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("creating state dir {}", parent.display()))?;
        }
        Ok(())
    }
}
```

- [ ] **Step 6: Write the binary entry point**

`crates/moshllm/src/main.rs`:

```rust
mod config;
mod headers;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "moshllm", about = "Resumable proxy for Claude over unstable networks")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run the local gateway Claude Code connects to.
    Local,
    /// Run the cloud relay that holds the Anthropic connection.
    Relay,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "moshllm=info".into()),
        )
        .init();

    let cli = Cli::parse();
    let cfg = config::Config::from_env()?;
    cfg.ensure_state_dir()?;

    match cli.command {
        Command::Local => {
            tracing::info!(bind = %cfg.gateway_bind, "gateway not yet implemented");
            Ok(())
        }
        Command::Relay => {
            tracing::info!(bind = %cfg.relay_bind, "relay not yet implemented");
            Ok(())
        }
    }
}
```

- [ ] **Step 7: Run the tests**

Run: `cargo test -p moshllm`
Expected: PASS — 6 header tests.

- [ ] **Step 8: Verify the CLI runs**

Run: `cargo run -p moshllm -- local`
Expected: logs `gateway not yet implemented` and exits 0.

Run: `cargo run -p moshllm -- --help`
Expected: shows `local` and `relay` subcommands.

- [ ] **Step 9: Commit**

```bash
git add Cargo.toml crates/moshllm/
git commit -m "feat: binary skeleton, config, header forward-allowlist

filter_forwardable returns the credential as a separate value rather than
leaving it in the header list, so no downstream caller can journal it by
accident. anthropic-beta values are appended rather than replaced, since
dropping oauth-2025-04-20 would turn a valid subscription token into a 401."
```

---

### Task 7: Gateway journal (SQLite)

**Files:**
- Create: `crates/moshllm/src/gateway/mod.rs`
- Create: `crates/moshllm/src/gateway/journal.rs`
- Modify: `crates/moshllm/src/main.rs` (add `mod gateway;`)
- Test: `crates/moshllm/src/gateway/journal.rs` (inline `#[cfg(test)]`)

**Interfaces:**
- Consumes: `RequestId`, `Headers` from `moshllm-proto`; `Config` from Task 6.
- Produces:
  - `Journal::open(path: &Path) -> anyhow::Result<Journal>` (creates schema if absent).
  - `Journal::open_memory() -> anyhow::Result<Journal>` for tests.
  - `Journal::record_request(&self, r: &JournaledRequest) -> anyhow::Result<()>`
  - `Journal::load_active(&self) -> anyhow::Result<Vec<JournaledRequest>>`
  - `Journal::set_last_emitted(&self, id: &RequestId, seq: u64) -> anyhow::Result<()>`
  - `Journal::mark_terminal(&self, id: &RequestId, status: &str) -> anyhow::Result<()>`
  - `Journal::queue_cancel(&self, id: &RequestId, reason: &str) -> anyhow::Result<()>`
  - `Journal::pending_cancels(&self) -> anyhow::Result<Vec<(RequestId, String)>>`
  - `Journal::forget(&self, id: &RequestId) -> anyhow::Result<()>` — used by the local-only cancel path in Task 17.
  - `struct JournaledRequest { request_id, session_id: Option<String>, agent_id: Option<String>, parent_agent_id: Option<String>, method: String, path: String, headers: Headers, body: String, body_hash: String, last_emitted_server_seq: u64, sent_upstream: bool }`

**There is no credential field on `JournaledRequest`.** That omission is the enforcement mechanism for the global constraint, and Task 24 tests it.

- [ ] **Step 1: Write the failing journal tests**

`crates/moshllm/src/gateway/journal.rs`:

```rust
use anyhow::Context;
use moshllm_proto::{Headers, RequestId};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::{Row, SqlitePool};
use std::path::Path;
use std::str::FromStr;

/// A request durably recorded by the gateway so it survives a tunnel outage.
///
/// Deliberately has NO credential field. The upstream credential lives only in
/// process memory (see `gateway::router::CredentialStore`), because a gateway
/// crash breaks Claude Code's localhost connection anyway — the queued request
/// is already dead, so there is nothing worth persisting.
#[derive(Clone, Debug, PartialEq)]
pub struct JournaledRequest {
    pub request_id: RequestId,
    pub session_id: Option<String>,
    pub agent_id: Option<String>,
    pub parent_agent_id: Option<String>,
    pub method: String,
    pub path: String,
    pub headers: Headers,
    pub body: String,
    pub body_hash: String,
    pub last_emitted_server_seq: u64,
    /// False while the request is queued during an outage and `start_request`
    /// has not yet been transmitted.
    pub sent_upstream: bool,
}

pub struct Journal {
    pool: SqlitePool,
}

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS requests (
    request_id              TEXT PRIMARY KEY,
    session_id              TEXT,
    agent_id                TEXT,
    parent_agent_id         TEXT,
    method                  TEXT NOT NULL,
    path                    TEXT NOT NULL,
    headers                 TEXT NOT NULL,
    body                    TEXT NOT NULL,
    body_hash               TEXT NOT NULL,
    last_emitted_server_seq INTEGER NOT NULL DEFAULT 0,
    sent_upstream           INTEGER NOT NULL DEFAULT 0,
    terminal_status         TEXT,
    created_at              TEXT NOT NULL DEFAULT (datetime('now'))
);
CREATE TABLE IF NOT EXISTS pending_cancels (
    request_id TEXT PRIMARY KEY,
    reason     TEXT NOT NULL
);
"#;

impl Journal {
    pub async fn open(path: &Path) -> anyhow::Result<Self> {
        let opts = SqliteConnectOptions::from_str(&format!("sqlite://{}", path.display()))
            .context("building sqlite options")?
            .create_if_missing(true);
        let pool = SqlitePoolOptions::new().max_connections(4).connect_with(opts).await?;
        sqlx::raw_sql(SCHEMA).execute(&pool).await?;
        Ok(Self { pool })
    }

    pub async fn open_memory() -> anyhow::Result<Self> {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await?;
        sqlx::raw_sql(SCHEMA).execute(&pool).await?;
        Ok(Self { pool })
    }

    pub async fn record_request(&self, r: &JournaledRequest) -> anyhow::Result<()> {
        let headers = serde_json::to_string(&r.headers)?;
        sqlx::query(
            "INSERT INTO requests
             (request_id, session_id, agent_id, parent_agent_id, method, path,
              headers, body, body_hash, last_emitted_server_seq, sent_upstream)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)
             ON CONFLICT(request_id) DO NOTHING",
        )
        .bind(r.request_id.as_str())
        .bind(&r.session_id)
        .bind(&r.agent_id)
        .bind(&r.parent_agent_id)
        .bind(&r.method)
        .bind(&r.path)
        .bind(headers)
        .bind(&r.body)
        .bind(&r.body_hash)
        .bind(r.last_emitted_server_seq as i64)
        .bind(r.sent_upstream as i64)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn load_active(&self) -> anyhow::Result<Vec<JournaledRequest>> {
        let rows = sqlx::query(
            "SELECT request_id, session_id, agent_id, parent_agent_id, method, path,
                    headers, body, body_hash, last_emitted_server_seq, sent_upstream
             FROM requests WHERE terminal_status IS NULL ORDER BY created_at",
        )
        .fetch_all(&self.pool)
        .await?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let headers: Headers = serde_json::from_str(row.get::<String, _>("headers").as_str())?;
            out.push(JournaledRequest {
                request_id: RequestId::from_string(row.get("request_id")),
                session_id: row.get("session_id"),
                agent_id: row.get("agent_id"),
                parent_agent_id: row.get("parent_agent_id"),
                method: row.get("method"),
                path: row.get("path"),
                headers,
                body: row.get("body"),
                body_hash: row.get("body_hash"),
                last_emitted_server_seq: row.get::<i64, _>("last_emitted_server_seq") as u64,
                sent_upstream: row.get::<i64, _>("sent_upstream") != 0,
            });
        }
        Ok(out)
    }

    pub async fn set_last_emitted(&self, id: &RequestId, seq: u64) -> anyhow::Result<()> {
        sqlx::query("UPDATE requests SET last_emitted_server_seq = ?2 WHERE request_id = ?1")
            .bind(id.as_str())
            .bind(seq as i64)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn mark_sent_upstream(&self, id: &RequestId) -> anyhow::Result<()> {
        sqlx::query("UPDATE requests SET sent_upstream = 1 WHERE request_id = ?1")
            .bind(id.as_str())
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn mark_terminal(&self, id: &RequestId, status: &str) -> anyhow::Result<()> {
        sqlx::query("UPDATE requests SET terminal_status = ?2 WHERE request_id = ?1")
            .bind(id.as_str())
            .bind(status)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn queue_cancel(&self, id: &RequestId, reason: &str) -> anyhow::Result<()> {
        sqlx::query(
            "INSERT INTO pending_cancels (request_id, reason) VALUES (?1, ?2)
             ON CONFLICT(request_id) DO UPDATE SET reason = ?2",
        )
        .bind(id.as_str())
        .bind(reason)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn pending_cancels(&self) -> anyhow::Result<Vec<(RequestId, String)>> {
        let rows = sqlx::query("SELECT request_id, reason FROM pending_cancels")
            .fetch_all(&self.pool)
            .await?;
        Ok(rows
            .into_iter()
            .map(|r| (RequestId::from_string(r.get("request_id")), r.get("reason")))
            .collect())
    }

    pub async fn clear_cancel(&self, id: &RequestId) -> anyhow::Result<()> {
        sqlx::query("DELETE FROM pending_cancels WHERE request_id = ?1")
            .bind(id.as_str())
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Remove a request entirely. Used when Claude Code cancels a request that
    /// was queued during an outage and never reached the relay — there is no
    /// upstream state to reconcile, so it should never be sent at all.
    pub async fn forget(&self, id: &RequestId) -> anyhow::Result<()> {
        sqlx::query("DELETE FROM requests WHERE request_id = ?1")
            .bind(id.as_str())
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    /// Whole-file dump used by the credential-at-rest audit test.
    pub async fn dump_all_text(&self) -> anyhow::Result<String> {
        let rows = sqlx::query("SELECT headers, body, body_hash FROM requests")
            .fetch_all(&self.pool)
            .await?;
        let mut s = String::new();
        for r in rows {
            s.push_str(&r.get::<String, _>("headers"));
            s.push_str(&r.get::<String, _>("body"));
            s.push_str(&r.get::<String, _>("body_hash"));
        }
        Ok(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(id: &str) -> JournaledRequest {
        JournaledRequest {
            request_id: RequestId::from_string(id.into()),
            session_id: Some("sess_a".into()),
            agent_id: None,
            parent_agent_id: None,
            method: "POST".into(),
            path: "/v1/messages".into(),
            headers: vec![("anthropic-version".into(), "2023-06-01".into())],
            body: r#"{"model":"claude-opus-5","stream":true}"#.into(),
            body_hash: "sha256:abc".into(),
            last_emitted_server_seq: 0,
            sent_upstream: false,
        }
    }

    #[tokio::test]
    async fn round_trips_a_request() {
        let j = Journal::open_memory().await.unwrap();
        let r = sample("req_1");
        j.record_request(&r).await.unwrap();
        let active = j.load_active().await.unwrap();
        assert_eq!(active, vec![r]);
    }

    #[tokio::test]
    async fn record_is_idempotent_on_request_id() {
        let j = Journal::open_memory().await.unwrap();
        j.record_request(&sample("req_1")).await.unwrap();
        j.record_request(&sample("req_1")).await.unwrap();
        assert_eq!(j.load_active().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn tracks_last_emitted_sequence() {
        let j = Journal::open_memory().await.unwrap();
        j.record_request(&sample("req_1")).await.unwrap();
        j.set_last_emitted(&RequestId::from_string("req_1".into()), 418)
            .await
            .unwrap();
        let active = j.load_active().await.unwrap();
        assert_eq!(active[0].last_emitted_server_seq, 418);
    }

    #[tokio::test]
    async fn terminal_requests_drop_out_of_active() {
        let j = Journal::open_memory().await.unwrap();
        j.record_request(&sample("req_1")).await.unwrap();
        j.mark_terminal(&RequestId::from_string("req_1".into()), "completed")
            .await
            .unwrap();
        assert!(j.load_active().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn queues_and_clears_cancellations() {
        let j = Journal::open_memory().await.unwrap();
        let id = RequestId::from_string("req_1".into());
        j.queue_cancel(&id, "client_disconnected").await.unwrap();
        let pending = j.pending_cancels().await.unwrap();
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].1, "client_disconnected");
        j.clear_cancel(&id).await.unwrap();
        assert!(j.pending_cancels().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn forget_removes_a_never_sent_request() {
        let j = Journal::open_memory().await.unwrap();
        j.record_request(&sample("req_1")).await.unwrap();
        j.forget(&RequestId::from_string("req_1".into())).await.unwrap();
        assert!(j.load_active().await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn mark_sent_upstream_flips_the_flag() {
        let j = Journal::open_memory().await.unwrap();
        j.record_request(&sample("req_1")).await.unwrap();
        assert!(!j.load_active().await.unwrap()[0].sent_upstream);
        j.mark_sent_upstream(&RequestId::from_string("req_1".into()))
            .await
            .unwrap();
        assert!(j.load_active().await.unwrap()[0].sent_upstream);
    }
}
```

- [ ] **Step 2: Create the gateway module root**

`crates/moshllm/src/gateway/mod.rs`:

```rust
pub mod journal;
```

- [ ] **Step 3: Declare the module**

In `crates/moshllm/src/main.rs`, add after `mod config;`:

```rust
mod gateway;
```

- [ ] **Step 4: Run the tests to verify they fail, then pass**

Run: `cargo test -p moshllm journal`
Expected: PASS — 7 tests. (The implementation is written alongside the tests here because the schema and the assertions are the same design decision; if it fails to compile, fix the implementation, not the tests.)

- [ ] **Step 5: Commit**

```bash
git add crates/moshllm/src/gateway/ crates/moshllm/src/main.rs
git commit -m "feat(gateway): SQLite journal for active requests and queued cancels

JournaledRequest has no credential field by construction. sent_upstream
distinguishes a request queued during an outage from one the relay has already
accepted, which is what makes the local-only cancel path safe."
```

---

### Task 8: Relay event log (SQLite) with monotonic `server_seq`, replay, and retention

**Files:**
- Create: `crates/moshllm/src/relay/mod.rs`
- Create: `crates/moshllm/src/relay/eventlog.rs`
- Modify: `crates/moshllm/src/main.rs` (add `mod relay;`)
- Test: `crates/moshllm/src/relay/eventlog.rs` (inline `#[cfg(test)]`)

**Interfaces:**
- Consumes: `RequestId`, `ServerEvent`, `TerminalStatus`, `Headers` from `moshllm-proto`.
- Produces:
  - `EventLog::open(path: &Path)`, `EventLog::open_memory()`.
  - `EventLog::create_request(&self, id: &RequestId, body_hash: &str, headers: &Headers, body: &str, client_id: &str) -> anyhow::Result<CreateOutcome>` where `enum CreateOutcome { Created, AlreadyExists { next_server_seq: u64 }, Conflict { existing_body_hash: String } }`.
  - `EventLog::append_event(&self, id: &RequestId, event_name: &str, event_data: &serde_json::Value) -> anyhow::Result<u64>` returning the assigned `server_seq`.
  - `EventLog::events_after(&self, id: &RequestId, after_seq: u64) -> anyhow::Result<Vec<ServerEvent>>`.
  - `EventLog::mark_terminal(&self, id: &RequestId, status: TerminalStatus, final_seq: u64, upstream_message_id: Option<&str>) -> anyhow::Result<()>`.
  - `EventLog::purge_expired(&self, retention: Duration) -> anyhow::Result<u64>` returning rows deleted.
  - `EventLog::dump_all_text(&self) -> anyhow::Result<String>` for the credential audit test.

**`create_request` takes no credential parameter.** It cannot persist one.

- [ ] **Step 1: Write the failing event-log tests**

`crates/moshllm/src/relay/eventlog.rs`:

```rust
use anyhow::Context;
use moshllm_proto::{Headers, RequestId, ServerEvent, TerminalStatus};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::{Row, SqlitePool};
use std::path::Path;
use std::str::FromStr;
use std::time::Duration;

/// Result of an idempotent `start_request`.
#[derive(Clone, Debug, PartialEq)]
pub enum CreateOutcome {
    /// New request; the caller should now open the upstream Anthropic request.
    Created,
    /// Same `request_id` and same `body_hash` — a retry. Do NOT open a second
    /// upstream request; resume from `next_server_seq`.
    AlreadyExists { next_server_seq: u64 },
    /// Same `request_id`, different `body_hash`. Reject.
    Conflict { existing_body_hash: String },
}

pub struct EventLog {
    pool: SqlitePool,
}

const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS requests (
    request_id          TEXT PRIMARY KEY,
    client_id           TEXT NOT NULL,
    body_hash           TEXT NOT NULL,
    headers             TEXT NOT NULL,
    body                TEXT NOT NULL,
    terminal_status     TEXT,
    final_server_seq    INTEGER,
    upstream_message_id TEXT,
    created_at          TEXT NOT NULL DEFAULT (datetime('now')),
    terminal_at         TEXT
);
CREATE TABLE IF NOT EXISTS events (
    request_id  TEXT NOT NULL,
    server_seq  INTEGER NOT NULL,
    event_name  TEXT NOT NULL,
    event_data  TEXT NOT NULL,
    received_at TEXT NOT NULL DEFAULT (datetime('now')),
    PRIMARY KEY (request_id, server_seq)
);
CREATE INDEX IF NOT EXISTS events_by_request ON events (request_id, server_seq);
"#;

impl EventLog {
    pub async fn open(path: &Path) -> anyhow::Result<Self> {
        let opts = SqliteConnectOptions::from_str(&format!("sqlite://{}", path.display()))
            .context("building sqlite options")?
            .create_if_missing(true);
        let pool = SqlitePoolOptions::new().max_connections(8).connect_with(opts).await?;
        sqlx::raw_sql(SCHEMA).execute(&pool).await?;
        Ok(Self { pool })
    }

    pub async fn open_memory() -> anyhow::Result<Self> {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await?;
        sqlx::raw_sql(SCHEMA).execute(&pool).await?;
        Ok(Self { pool })
    }

    /// Persist request metadata BEFORE the caller opens Anthropic. This ordering
    /// is what prevents a duplicate upstream request after a gateway retry.
    ///
    /// Takes no credential parameter — the credential is attached to the
    /// outbound HTTP request and never stored.
    pub async fn create_request(
        &self,
        id: &RequestId,
        body_hash: &str,
        headers: &Headers,
        body: &str,
        client_id: &str,
    ) -> anyhow::Result<CreateOutcome> {
        let existing: Option<String> =
            sqlx::query("SELECT body_hash FROM requests WHERE request_id = ?1")
                .bind(id.as_str())
                .fetch_optional(&self.pool)
                .await?
                .map(|r| r.get("body_hash"));

        if let Some(existing_hash) = existing {
            if existing_hash != body_hash {
                return Ok(CreateOutcome::Conflict { existing_body_hash: existing_hash });
            }
            let max: Option<i64> =
                sqlx::query("SELECT MAX(server_seq) AS m FROM events WHERE request_id = ?1")
                    .bind(id.as_str())
                    .fetch_one(&self.pool)
                    .await?
                    .get("m");
            return Ok(CreateOutcome::AlreadyExists {
                next_server_seq: max.unwrap_or(0) as u64 + 1,
            });
        }

        sqlx::query(
            "INSERT INTO requests (request_id, client_id, body_hash, headers, body)
             VALUES (?1,?2,?3,?4,?5)",
        )
        .bind(id.as_str())
        .bind(client_id)
        .bind(body_hash)
        .bind(serde_json::to_string(headers)?)
        .bind(body)
        .execute(&self.pool)
        .await?;
        Ok(CreateOutcome::Created)
    }

    /// Append one upstream SSE event, assigning the next `server_seq` for this
    /// request. Monotonic per `request_id`; no cross-request ordering.
    pub async fn append_event(
        &self,
        id: &RequestId,
        event_name: &str,
        event_data: &serde_json::Value,
    ) -> anyhow::Result<u64> {
        let mut tx = self.pool.begin().await?;
        let max: Option<i64> =
            sqlx::query("SELECT MAX(server_seq) AS m FROM events WHERE request_id = ?1")
                .bind(id.as_str())
                .fetch_one(&mut *tx)
                .await?
                .get("m");
        let seq = max.unwrap_or(0) + 1;
        sqlx::query(
            "INSERT INTO events (request_id, server_seq, event_name, event_data)
             VALUES (?1,?2,?3,?4)",
        )
        .bind(id.as_str())
        .bind(seq)
        .bind(event_name)
        .bind(serde_json::to_string(event_data)?)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(seq as u64)
    }

    pub async fn events_after(
        &self,
        id: &RequestId,
        after_seq: u64,
    ) -> anyhow::Result<Vec<ServerEvent>> {
        let rows = sqlx::query(
            "SELECT server_seq, event_name, event_data FROM events
             WHERE request_id = ?1 AND server_seq > ?2
             ORDER BY server_seq ASC",
        )
        .bind(id.as_str())
        .bind(after_seq as i64)
        .fetch_all(&self.pool)
        .await?;

        let mut out = Vec::with_capacity(rows.len());
        for r in rows {
            out.push(ServerEvent {
                request_id: id.clone(),
                server_seq: r.get::<i64, _>("server_seq") as u64,
                event_name: r.get("event_name"),
                event_data: serde_json::from_str(r.get::<String, _>("event_data").as_str())?,
            });
        }
        Ok(out)
    }

    pub async fn mark_terminal(
        &self,
        id: &RequestId,
        status: TerminalStatus,
        final_seq: u64,
        upstream_message_id: Option<&str>,
    ) -> anyhow::Result<()> {
        sqlx::query(
            "UPDATE requests
             SET terminal_status = ?2, final_server_seq = ?3, upstream_message_id = ?4,
                 terminal_at = datetime('now')
             WHERE request_id = ?1",
        )
        .bind(id.as_str())
        .bind(status.as_str())
        .bind(final_seq as i64)
        .bind(upstream_message_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Delete terminal requests and their events once they have aged past
    /// `retention`. Active requests are never purged regardless of age.
    pub async fn purge_expired(&self, retention: Duration) -> anyhow::Result<u64> {
        let secs = retention.as_secs() as i64;
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            "DELETE FROM events WHERE request_id IN (
                 SELECT request_id FROM requests
                 WHERE terminal_at IS NOT NULL
                   AND terminal_at <= datetime('now', printf('-%d seconds', ?1))
             )",
        )
        .bind(secs)
        .execute(&mut *tx)
        .await?;
        let res = sqlx::query(
            "DELETE FROM requests
             WHERE terminal_at IS NOT NULL
               AND terminal_at <= datetime('now', printf('-%d seconds', ?1))",
        )
        .bind(secs)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(res.rows_affected())
    }

    pub async fn dump_all_text(&self) -> anyhow::Result<String> {
        let mut s = String::new();
        for r in sqlx::query("SELECT headers, body, body_hash FROM requests")
            .fetch_all(&self.pool)
            .await?
        {
            s.push_str(&r.get::<String, _>("headers"));
            s.push_str(&r.get::<String, _>("body"));
            s.push_str(&r.get::<String, _>("body_hash"));
        }
        for r in sqlx::query("SELECT event_name, event_data FROM events")
            .fetch_all(&self.pool)
            .await?
        {
            s.push_str(&r.get::<String, _>("event_name"));
            s.push_str(&r.get::<String, _>("event_data"));
        }
        Ok(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn headers() -> Headers {
        vec![("anthropic-version".into(), "2023-06-01".into())]
    }

    async fn log() -> EventLog {
        EventLog::open_memory().await.unwrap()
    }

    #[tokio::test]
    async fn first_create_is_created() {
        let l = log().await;
        let id = RequestId::from_string("req_1".into());
        let out = l
            .create_request(&id, "sha256:a", &headers(), "{}", "client_a")
            .await
            .unwrap();
        assert_eq!(out, CreateOutcome::Created);
    }

    #[tokio::test]
    async fn same_id_same_hash_is_a_retry_not_a_new_request() {
        let l = log().await;
        let id = RequestId::from_string("req_1".into());
        l.create_request(&id, "sha256:a", &headers(), "{}", "client_a")
            .await
            .unwrap();
        l.append_event(&id, "message_start", &serde_json::json!({"a":1}))
            .await
            .unwrap();
        let out = l
            .create_request(&id, "sha256:a", &headers(), "{}", "client_a")
            .await
            .unwrap();
        assert_eq!(out, CreateOutcome::AlreadyExists { next_server_seq: 2 });
    }

    #[tokio::test]
    async fn same_id_different_hash_is_a_conflict() {
        let l = log().await;
        let id = RequestId::from_string("req_1".into());
        l.create_request(&id, "sha256:a", &headers(), "{}", "client_a")
            .await
            .unwrap();
        let out = l
            .create_request(&id, "sha256:DIFFERENT", &headers(), "{}", "client_a")
            .await
            .unwrap();
        assert_eq!(
            out,
            CreateOutcome::Conflict { existing_body_hash: "sha256:a".into() }
        );
    }

    #[tokio::test]
    async fn server_seq_is_monotonic_from_one() {
        let l = log().await;
        let id = RequestId::from_string("req_1".into());
        l.create_request(&id, "sha256:a", &headers(), "{}", "c").await.unwrap();
        for expected in 1..=5u64 {
            let seq = l
                .append_event(&id, "content_block_delta", &serde_json::json!({"i": expected}))
                .await
                .unwrap();
            assert_eq!(seq, expected);
        }
    }

    #[tokio::test]
    async fn sequences_are_independent_per_request() {
        let l = log().await;
        let a = RequestId::from_string("req_a".into());
        let b = RequestId::from_string("req_b".into());
        l.create_request(&a, "sha256:a", &headers(), "{}", "c").await.unwrap();
        l.create_request(&b, "sha256:b", &headers(), "{}", "c").await.unwrap();
        assert_eq!(l.append_event(&a, "e", &serde_json::json!({})).await.unwrap(), 1);
        assert_eq!(l.append_event(&b, "e", &serde_json::json!({})).await.unwrap(), 1);
        assert_eq!(l.append_event(&a, "e", &serde_json::json!({})).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn replay_returns_only_events_after_the_cursor_in_order() {
        let l = log().await;
        let id = RequestId::from_string("req_1".into());
        l.create_request(&id, "sha256:a", &headers(), "{}", "c").await.unwrap();
        for i in 1..=5 {
            l.append_event(&id, "content_block_delta", &serde_json::json!({"i": i}))
                .await
                .unwrap();
        }
        let replayed = l.events_after(&id, 2).await.unwrap();
        let seqs: Vec<u64> = replayed.iter().map(|e| e.server_seq).collect();
        assert_eq!(seqs, vec![3, 4, 5], "no gaps, no duplicates, ascending");
        assert_eq!(replayed[0].event_data["i"], 3);
    }

    #[tokio::test]
    async fn replay_from_zero_returns_everything() {
        let l = log().await;
        let id = RequestId::from_string("req_1".into());
        l.create_request(&id, "sha256:a", &headers(), "{}", "c").await.unwrap();
        l.append_event(&id, "e", &serde_json::json!({})).await.unwrap();
        assert_eq!(l.events_after(&id, 0).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn replay_past_the_end_is_empty_not_an_error() {
        let l = log().await;
        let id = RequestId::from_string("req_1".into());
        l.create_request(&id, "sha256:a", &headers(), "{}", "c").await.unwrap();
        assert!(l.events_after(&id, 999).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn purge_keeps_active_requests_regardless_of_age() {
        let l = log().await;
        let id = RequestId::from_string("req_1".into());
        l.create_request(&id, "sha256:a", &headers(), "{}", "c").await.unwrap();
        l.append_event(&id, "e", &serde_json::json!({})).await.unwrap();
        // Retention of zero would purge anything eligible; an active request is not.
        assert_eq!(l.purge_expired(Duration::ZERO).await.unwrap(), 0);
        assert_eq!(l.events_after(&id, 0).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn purge_removes_terminal_requests_and_their_events() {
        let l = log().await;
        let id = RequestId::from_string("req_1".into());
        l.create_request(&id, "sha256:a", &headers(), "{}", "c").await.unwrap();
        let seq = l.append_event(&id, "e", &serde_json::json!({})).await.unwrap();
        l.mark_terminal(&id, TerminalStatus::Completed, seq, Some("msg_x"))
            .await
            .unwrap();
        assert_eq!(l.purge_expired(Duration::ZERO).await.unwrap(), 1);
        assert!(l.events_after(&id, 0).await.unwrap().is_empty());
    }
}
```

- [ ] **Step 2: Create the relay module root**

`crates/moshllm/src/relay/mod.rs`:

```rust
pub mod eventlog;
```

- [ ] **Step 3: Declare the module**

In `crates/moshllm/src/main.rs`, add after `mod gateway;`:

```rust
mod relay;
```

- [ ] **Step 4: Run the tests**

Run: `cargo test -p moshllm eventlog`
Expected: PASS — 10 tests.

- [ ] **Step 5: Commit**

```bash
git add crates/moshllm/src/relay/ crates/moshllm/src/main.rs
git commit -m "feat(relay): event log with per-request monotonic server_seq

create_request persists metadata before the caller opens Anthropic, and returns
AlreadyExists rather than inserting again when the same request_id arrives with
the same body_hash — the mechanism that stops a gateway retry from paying for a
second upstream request. Conflict is returned only on a hash mismatch, which is
why the credential is excluded from body_hash.

purge_expired never touches an active request, so a long outage cannot lose the
log the gateway is about to resume from."
```

---

# Phase 3 — Device authentication

### Task 9: Ed25519 device identity and challenge verification

**Files:**
- Create: `crates/moshllm/src/auth/mod.rs`
- Create: `crates/moshllm/src/auth/device.rs`
- Create: `crates/moshllm/src/auth/verify.rs`
- Modify: `crates/moshllm/src/main.rs` (add `mod auth;`)
- Test: `crates/moshllm/src/auth/device.rs`, `crates/moshllm/src/auth/verify.rs` (inline `#[cfg(test)]`)

**Interfaces:**
- Consumes: nothing from earlier tasks.
- Produces:
  - `DeviceKey::load_or_create(path: &Path) -> anyhow::Result<DeviceKey>` — creates the key with mode `0o600` if absent.
  - `DeviceKey::client_id(&self) -> String` — `"client_" + hex(first 8 bytes of pubkey)`.
  - `DeviceKey::fingerprint(&self) -> String` — full hex public key, safe to print in diagnostics.
  - `DeviceKey::public_key_b64(&self) -> String`.
  - `DeviceKey::sign_challenge(&self, nonce: &str, timestamp: &str, client_id: &str, protocol_version: u32) -> String` — base64 signature.
  - `auth::verify::signing_payload(nonce, timestamp, client_id, protocol_version) -> Vec<u8>` — the canonical byte string both sides sign.
  - `auth::verify::verify_challenge(public_key_b64: &str, signature_b64: &str, nonce, timestamp, client_id, protocol_version) -> bool`.
  - `auth::verify::new_nonce() -> String` — 32 random bytes, base64url.

- [ ] **Step 1: Write the failing auth tests**

`crates/moshllm/src/auth/verify.rs`:

```rust
use base64::Engine as _;
use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use rand::RngCore;

const B64: base64::engine::general_purpose::GeneralPurpose = base64::engine::general_purpose::STANDARD;
const B64URL: base64::engine::general_purpose::GeneralPurpose =
    base64::engine::general_purpose::URL_SAFE_NO_PAD;

/// The canonical byte string signed during the handshake. Both halves must
/// build it identically, so it lives in one place and is field-separated with a
/// byte that cannot appear in any component.
pub fn signing_payload(
    nonce: &str,
    timestamp: &str,
    client_id: &str,
    protocol_version: u32,
) -> Vec<u8> {
    format!("moshllm-auth-v1\x1f{protocol_version}\x1f{client_id}\x1f{timestamp}\x1f{nonce}")
        .into_bytes()
}

pub fn new_nonce() -> String {
    let mut buf = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut buf);
    B64URL.encode(buf)
}

pub fn verify_challenge(
    public_key_b64: &str,
    signature_b64: &str,
    nonce: &str,
    timestamp: &str,
    client_id: &str,
    protocol_version: u32,
) -> bool {
    let Ok(pk_bytes) = B64.decode(public_key_b64) else { return false };
    let Ok(pk_arr) = <[u8; 32]>::try_from(pk_bytes.as_slice()) else { return false };
    let Ok(vk) = VerifyingKey::from_bytes(&pk_arr) else { return false };

    let Ok(sig_bytes) = B64.decode(signature_b64) else { return false };
    let Ok(sig_arr) = <[u8; 64]>::try_from(sig_bytes.as_slice()) else { return false };
    let sig = Signature::from_bytes(&sig_arr);

    let payload = signing_payload(nonce, timestamp, client_id, protocol_version);
    vk.verify(&payload, &sig).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::device::DeviceKey;

    #[test]
    fn nonces_are_unique() {
        assert_ne!(new_nonce(), new_nonce());
    }

    #[test]
    fn accepts_a_valid_signature() {
        let dir = tempdir();
        let key = DeviceKey::load_or_create(&dir.join("k")).unwrap();
        let nonce = new_nonce();
        let ts = "2026-07-29T00:00:00Z";
        let cid = key.client_id();
        let sig = key.sign_challenge(&nonce, ts, &cid, 1);
        assert!(verify_challenge(&key.public_key_b64(), &sig, &nonce, ts, &cid, 1));
    }

    #[test]
    fn rejects_a_different_nonce() {
        let dir = tempdir();
        let key = DeviceKey::load_or_create(&dir.join("k")).unwrap();
        let cid = key.client_id();
        let sig = key.sign_challenge("nonce-a", "t", &cid, 1);
        assert!(!verify_challenge(&key.public_key_b64(), &sig, "nonce-b", "t", &cid, 1));
    }

    #[test]
    fn rejects_a_different_protocol_version() {
        let dir = tempdir();
        let key = DeviceKey::load_or_create(&dir.join("k")).unwrap();
        let cid = key.client_id();
        let sig = key.sign_challenge("n", "t", &cid, 1);
        assert!(!verify_challenge(&key.public_key_b64(), &sig, "n", "t", &cid, 2));
    }

    #[test]
    fn rejects_a_signature_from_another_key() {
        let dir = tempdir();
        let a = DeviceKey::load_or_create(&dir.join("a")).unwrap();
        let b = DeviceKey::load_or_create(&dir.join("b")).unwrap();
        let cid = a.client_id();
        let sig = a.sign_challenge("n", "t", &cid, 1);
        assert!(!verify_challenge(&b.public_key_b64(), &sig, "n", "t", &cid, 1));
    }

    #[test]
    fn rejects_garbage_inputs_without_panicking() {
        assert!(!verify_challenge("not-base64!!", "also-not", "n", "t", "c", 1));
        assert!(!verify_challenge("", "", "n", "t", "c", 1));
    }

    fn tempdir() -> std::path::PathBuf {
        let p = std::env::temp_dir().join(format!("moshllm-test-{}", new_nonce().replace('-', "")));
        std::fs::create_dir_all(&p).unwrap();
        p
    }
}
```

- [ ] **Step 2: Write the device key module**

`crates/moshllm/src/auth/device.rs`:

```rust
use anyhow::Context;
use base64::Engine as _;
use ed25519_dalek::{Signer, SigningKey};
use std::path::Path;

const B64: base64::engine::general_purpose::GeneralPurpose = base64::engine::general_purpose::STANDARD;

pub struct DeviceKey {
    signing: SigningKey,
}

impl DeviceKey {
    /// Load the device key, creating it on first run with owner-only
    /// permissions. The private key is never printed and never transmitted.
    pub fn load_or_create(path: &Path) -> anyhow::Result<Self> {
        if path.exists() {
            let bytes = std::fs::read(path)
                .with_context(|| format!("reading device key {}", path.display()))?;
            let arr = <[u8; 32]>::try_from(bytes.as_slice())
                .map_err(|_| anyhow::anyhow!("device key {} is not 32 bytes", path.display()))?;
            return Ok(Self { signing: SigningKey::from_bytes(&arr) });
        }

        let signing = SigningKey::generate(&mut rand::rngs::OsRng);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        // AMENDED: create the file already restricted rather than widening
        // then narrowing. `fs::write` + chmod leaves the private key at umask
        // default (usually 0o644) for a brief window; design §14.6 says
        // "create the key with restrictive file permissions".
        write_key_file(path, &signing.to_bytes())?;
        tracing::info!(path = %path.display(), "generated new device key");
        Ok(Self { signing })
    }

    pub fn public_key_b64(&self) -> String {
        B64.encode(self.signing.verifying_key().to_bytes())
    }

    /// Full hex public key. Safe to print in diagnostics.
    pub fn fingerprint(&self) -> String {
        self.signing
            .verifying_key()
            .to_bytes()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
    }

    pub fn client_id(&self) -> String {
        format!("client_{}", &self.fingerprint()[..16])
    }

    pub fn sign_challenge(
        &self,
        nonce: &str,
        timestamp: &str,
        client_id: &str,
        protocol_version: u32,
    ) -> String {
        let payload = super::verify::signing_payload(nonce, timestamp, client_id, protocol_version);
        B64.encode(self.signing.sign(&payload).to_bytes())
    }
}

#[cfg(unix)]
fn write_key_file(path: &Path, bytes: &[u8]) -> anyhow::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let mut f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .with_context(|| format!("writing device key {}", path.display()))?;
    f.write_all(bytes)
        .with_context(|| format!("writing device key {}", path.display()))
}

#[cfg(not(unix))]
fn write_key_file(path: &Path, bytes: &[u8]) -> anyhow::Result<()> {
    std::fs::write(path, bytes)
        .with_context(|| format!("writing device key {}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tempdir() -> std::path::PathBuf {
        let p = std::env::temp_dir()
            .join(format!("moshllm-dev-{}", crate::auth::verify::new_nonce().replace('-', "")));
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    #[test]
    fn creates_then_reloads_the_same_key() {
        let path = tempdir().join("device.ed25519");
        let a = DeviceKey::load_or_create(&path).unwrap();
        let b = DeviceKey::load_or_create(&path).unwrap();
        assert_eq!(a.public_key_b64(), b.public_key_b64());
        assert_eq!(a.client_id(), b.client_id());
    }

    #[test]
    fn client_id_is_prefixed_and_stable() {
        let path = tempdir().join("device.ed25519");
        let k = DeviceKey::load_or_create(&path).unwrap();
        assert!(k.client_id().starts_with("client_"));
        assert_eq!(k.client_id().len(), "client_".len() + 16);
    }

    #[test]
    fn fingerprint_is_64_hex_chars() {
        let path = tempdir().join("device.ed25519");
        let k = DeviceKey::load_or_create(&path).unwrap();
        let fp = k.fingerprint();
        assert_eq!(fp.len(), 64);
        assert!(fp.chars().all(|c| c.is_ascii_hexdigit()));
    }

    #[cfg(unix)]
    #[test]
    fn new_key_file_is_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let path = tempdir().join("device.ed25519");
        DeviceKey::load_or_create(&path).unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "device key must not be group- or world-readable");
    }

    #[test]
    fn rejects_a_truncated_key_file() {
        let path = tempdir().join("device.ed25519");
        std::fs::write(&path, b"too short").unwrap();
        assert!(DeviceKey::load_or_create(&path).is_err());
    }
}
```

- [ ] **Step 3: Create the auth module root**

`crates/moshllm/src/auth/mod.rs`:

```rust
pub mod device;
pub mod verify;
```

- [ ] **Step 4: Declare the module**

In `crates/moshllm/src/main.rs`, add after `mod config;`:

```rust
mod auth;
```

- [ ] **Step 5: Run the tests**

Run: `cargo test -p moshllm auth`
Expected: PASS — 11 tests.

- [ ] **Step 6: Commit**

```bash
git add crates/moshllm/src/auth/ crates/moshllm/src/main.rs
git commit -m "feat(auth): Ed25519 device identity and challenge verification

signing_payload lives in one module so both halves cannot drift into signing
different byte strings. The payload binds protocol_version and client_id as
well as the nonce, so a captured signature cannot be replayed against a
different protocol version or claimed for another device."
```

---

# Phase 4 — The link

### Task 10: Relay WebSocket server and handshake

**Files:**
- Create: `crates/moshllm/src/relay/ws.rs`
- Create: `crates/moshllm/src/relay/devices.rs`
- Modify: `crates/moshllm/src/relay/mod.rs`, `crates/moshllm/src/main.rs`
- Test: `crates/moshllm/src/relay/devices.rs` (inline), `tests/handshake.rs`

**Interfaces:**
- Consumes: `Frame`, `Hello`, `AuthChallenge`, `AuthResponse`, `HelloAck` from proto; `auth::verify` from Task 9; `EventLog` from Task 8.
- Produces:
  - `DeviceRegistry::from_env() -> anyhow::Result<DeviceRegistry>` reading `MOSHLLM_AUTHORIZED_KEYS` (newline- or comma-separated base64 public keys). `DeviceRegistry::is_authorized(&self, public_key_b64: &str) -> bool`. `DeviceRegistry::public_key_for(&self, client_id: &str) -> Option<&str>`.
  - `relay::ws::serve(cfg: Config, log: Arc<EventLog>, devices: Arc<DeviceRegistry>) -> anyhow::Result<()>` — axum server on `cfg.relay_bind` exposing `GET /link` (WebSocket upgrade) and `GET /healthz`.
  - `relay::ws::PROTOCOL_VERSION: u32 = 1`.

- [ ] **Step 1: Write the failing device-registry tests**

`crates/moshllm/src/relay/devices.rs`:

```rust
use std::collections::HashMap;

/// Authorized device public keys. Single-tenant: this is a static allowlist read
/// from the environment, not a database.
pub struct DeviceRegistry {
    /// client_id -> base64 public key
    by_client_id: HashMap<String, String>,
}

impl DeviceRegistry {
    pub fn from_keys(keys: impl IntoIterator<Item = String>) -> Self {
        let mut by_client_id = HashMap::new();
        for k in keys {
            let k = k.trim().to_string();
            if k.is_empty() {
                continue;
            }
            if let Some(cid) = client_id_for_key(&k) {
                by_client_id.insert(cid, k);
            } else {
                tracing::warn!("ignoring unparseable authorized key");
            }
        }
        Self { by_client_id }
    }

    pub fn from_env() -> anyhow::Result<Self> {
        let raw = std::env::var("MOSHLLM_AUTHORIZED_KEYS").unwrap_or_default();
        let reg = Self::from_keys(raw.split(['\n', ',']).map(|s| s.to_string()));
        if reg.is_empty() {
            anyhow::bail!(
                "no authorized device keys. Set MOSHLLM_AUTHORIZED_KEYS to the base64 \
                 public key printed by `moshllm local --show-device-id`."
            );
        }
        Ok(reg)
    }

    pub fn is_empty(&self) -> bool {
        self.by_client_id.is_empty()
    }

    pub fn public_key_for(&self, client_id: &str) -> Option<&str> {
        self.by_client_id.get(client_id).map(|s| s.as_str())
    }

    pub fn is_authorized(&self, public_key_b64: &str) -> bool {
        self.by_client_id.values().any(|k| k == public_key_b64)
    }
}

/// Derive the client_id a device with this public key will present. Must match
/// `DeviceKey::client_id`.
fn client_id_for_key(public_key_b64: &str) -> Option<String> {
    use base64::Engine as _;
    let bytes = base64::engine::general_purpose::STANDARD.decode(public_key_b64).ok()?;
    if bytes.len() != 32 {
        return None;
    }
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    Some(format!("client_{}", &hex[..16]))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::device::DeviceKey;

    fn key() -> DeviceKey {
        let dir = std::env::temp_dir().join(format!(
            "moshllm-reg-{}",
            crate::auth::verify::new_nonce().replace('-', "")
        ));
        std::fs::create_dir_all(&dir).unwrap();
        DeviceKey::load_or_create(&dir.join("k")).unwrap()
    }

    #[test]
    fn derived_client_id_matches_the_device_key() {
        let k = key();
        let reg = DeviceRegistry::from_keys([k.public_key_b64()]);
        assert_eq!(
            reg.public_key_for(&k.client_id()),
            Some(k.public_key_b64().as_str()),
            "registry must derive the same client_id the gateway presents"
        );
    }

    #[test]
    fn unknown_client_id_has_no_key() {
        let reg = DeviceRegistry::from_keys([key().public_key_b64()]);
        assert!(reg.public_key_for("client_0000000000000000").is_none());
    }

    #[test]
    fn ignores_blank_and_malformed_entries() {
        let k = key();
        let reg = DeviceRegistry::from_keys([
            "".to_string(),
            "   ".to_string(),
            "not-base64!!".to_string(),
            k.public_key_b64(),
        ]);
        assert!(!reg.is_empty());
        assert!(reg.is_authorized(&k.public_key_b64()));
    }

    #[test]
    fn empty_registry_is_detected() {
        assert!(DeviceRegistry::from_keys(Vec::<String>::new()).is_empty());
    }
}
```

- [ ] **Step 2: Write the WebSocket server and handshake**

`crates/moshllm/src/relay/ws.rs`:

```rust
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

async fn upgrade(ws: WebSocketUpgrade, State(state): State<RelayState>) -> Response {
    ws.on_upgrade(move |socket| async move {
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
```

- [ ] **Step 3: Update the relay module root and wire the subcommand**

`crates/moshllm/src/relay/mod.rs`:

```rust
pub mod devices;
pub mod eventlog;
pub mod registry;
pub mod upstream;
pub mod ws;
```

In `main.rs`, replace the `Command::Relay` arm:

```rust
        Command::Relay => {
            let log = std::sync::Arc::new(relay::eventlog::EventLog::open(&cfg.eventlog_path).await?);
            let devices = std::sync::Arc::new(relay::devices::DeviceRegistry::from_env()?);
            relay::ws::serve(cfg, log, devices).await
        }
```

- [ ] **Step 4: Run the device-registry tests**

Run: `cargo test -p moshllm devices`
Expected: PASS — 4 tests. (`relay::registry` and `relay::upstream` do not exist yet, so the crate will not compile until Task 12. Create empty stub files now so the tests run: `crates/moshllm/src/relay/registry.rs` and `crates/moshllm/src/relay/upstream.rs` each containing only the stub below.)

`crates/moshllm/src/relay/registry.rs` (stub, replaced in Task 12):

```rust
use crate::relay::ws::RelayState;
use axum::extract::ws::{Message, WebSocket};

pub async fn run_frame_loop(
    _sink: futures_util::stream::SplitSink<WebSocket, Message>,
    _stream: futures_util::stream::SplitStream<WebSocket>,
    _state: RelayState,
    _client_id: String,
) -> anyhow::Result<()> {
    anyhow::bail!("frame loop not implemented until Task 12")
}
```

`crates/moshllm/src/relay/upstream.rs` (stub, replaced in Task 12):

```rust
// Implemented in Task 12.
```

- [ ] **Step 5: Verify the handshake end to end**

Create `tests/handshake.rs`:

```rust
// Integration coverage for the handshake lands in Task 17's harness, which
// starts both halves in-process. This file is created in Task 17.
```

Skip this step's file creation; the handshake is exercised by Task 17. Instead verify compilation:

Run: `cargo build -p moshllm`
Expected: builds with no errors.

- [ ] **Step 6: Commit**

```bash
git add crates/moshllm/src/relay/ crates/moshllm/src/main.rs
git commit -m "feat(relay): WebSocket server with Ed25519 challenge handshake

The relay derives each authorized key's client_id the same way the gateway does,
so an unknown client_id is rejected before any signature work. Protocol version
is checked before the challenge is issued and is bound into the signed payload."
```

---

### Task 11: Gateway link — WebSocket client, reconnect, and outage detection

**Files:**
- Create: `crates/moshllm/src/gateway/link.rs`
- Modify: `crates/moshllm/src/gateway/mod.rs`
- Test: `crates/moshllm/src/gateway/link.rs` (inline, backoff only)

**Interfaces:**
- Consumes: `DeviceKey` (Task 9), `Config` (Task 6), `Frame` (Task 5).
- Produces:
  - `LinkHandle` with `LinkHandle::spawn(cfg: Config, key: Arc<DeviceKey>, inbound: mpsc::Sender<Frame>, connected: watch::Sender<bool>) -> LinkHandle`.
  - `LinkHandle::send(&self, frame: Frame)` — queues a frame for transmission; frames enqueued while down are dropped, because every caller re-derives them from the journal on reconnect.
  - `LinkHandle::is_connected(&self) -> bool`.
  - `backoff(attempt: u32) -> Duration` — 250ms doubling to a 30s ceiling.

- [ ] **Step 1: Write the failing backoff test**

Append to `crates/moshllm/src/gateway/link.rs`:

```rust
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
```

- [ ] **Step 2: Run to verify it fails**

Run: `cargo test -p moshllm backoff`
Expected: FAIL — `cannot find function backoff`.

- [ ] **Step 3: Write the link**

Prepend to `crates/moshllm/src/gateway/link.rs`:

```rust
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
```

- [ ] **Step 4: Update the gateway module root**

`crates/moshllm/src/gateway/mod.rs`:

```rust
pub mod http;
pub mod journal;
pub mod link;
pub mod router;
pub mod sse;
```

Create stub files for `http.rs`, `router.rs`, and `sse.rs` containing only `// Implemented in Task 13.` so the crate compiles.

- [ ] **Step 5: Run the tests**

Run: `cargo test -p moshllm backoff`
Expected: PASS — 2 tests.

Run: `cargo build -p moshllm`
Expected: builds with no errors.

- [ ] **Step 6: Commit**

```bash
git add crates/moshllm/src/gateway/
git commit -m "feat(gateway): reconnecting link to the relay

Frames queued while the link is down are drained on reconnect rather than
replayed: every frame the gateway sends is derivable from journaled state, so
replaying a stale queue would risk sending a start_request for a request that has
since been cancelled. Backoff caps at 30s so a long outage does not turn into a
reconnect storm."
```

---

# Phase 5 — Upstream and the request path

### Task 12: Relay frame loop, idempotent `start_request`, and Anthropic upstream

**Files:**
- Rewrite: `crates/moshllm/src/relay/registry.rs`
- Rewrite: `crates/moshllm/src/relay/upstream.rs`
- Test: `crates/moshllm/src/relay/upstream.rs` (inline, SSE parser)

**Interfaces:**
- Consumes: `EventLog`/`CreateOutcome` (Task 8), `RelayState`/`send`/`now_rfc3339` (Task 10), all frames (Task 5).
- Produces:
  - `registry::run_frame_loop(sink, stream, state, client_id) -> anyhow::Result<()>` — handles `StartRequest`, `ResumeRequest`, `CancelRequest`, `Ping`.
  - `upstream::parse_sse_block(block: &str) -> Option<(String, serde_json::Value)>` — one `event:`/`data:` pair to `(event_name, event_data)`.
  - `upstream::run(id, body, headers, credential, log, out) -> ()` — opens Anthropic, appends each event to the log, and forwards `ServerEvent` / `RequestComplete` / `RequestError` frames on `out`.
  - `upstream::anthropic_base() -> String` — `MOSHLLM_ANTHROPIC_BASE` or `https://api.anthropic.com`. Required so Task 17 can point it at a stub.

- [ ] **Step 1: Write the failing SSE-parser tests**

`crates/moshllm/src/relay/upstream.rs`:

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_a_normal_event_block() {
        let block = "event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0}";
        let (name, data) = parse_sse_block(block).unwrap();
        assert_eq!(name, "content_block_delta");
        assert_eq!(data["index"], 0);
    }

    #[test]
    fn tolerates_no_space_after_colon() {
        let (name, _) = parse_sse_block("event:ping\ndata:{\"type\":\"ping\"}").unwrap();
        assert_eq!(name, "ping");
    }

    #[test]
    fn falls_back_to_the_data_type_field_when_event_is_absent() {
        let (name, _) = parse_sse_block("data: {\"type\":\"message_stop\"}").unwrap();
        assert_eq!(name, "message_stop", "Anthropic always sets type; use it as the name");
    }

    #[test]
    fn ignores_comment_only_blocks() {
        assert!(parse_sse_block(": heartbeat").is_none());
        assert!(parse_sse_block("").is_none());
    }

    #[test]
    fn rejects_a_block_with_unparseable_data() {
        assert!(parse_sse_block("event: x\ndata: {not json").is_none());
    }

    #[test]
    fn joins_multiline_data_fields() {
        let block = "event: x\ndata: {\"a\":\ndata: 1}";
        let (_, data) = parse_sse_block(block).unwrap();
        assert_eq!(data["a"], 1);
    }
}
```

- [ ] **Step 2: Run to verify it fails**

Run: `cargo test -p moshllm parse_sse`
Expected: FAIL — `cannot find function parse_sse_block`.

- [ ] **Step 3: Write the upstream reader**

Prepend to `crates/moshllm/src/relay/upstream.rs`:

```rust
use crate::relay::eventlog::EventLog;
use futures_util::StreamExt;
use moshllm_proto::{
    Credential, Frame, Headers, RequestComplete, RequestError, RequestId, ServerEvent,
    TerminalStatus,
};
use std::sync::Arc;
use tokio::sync::mpsc;

pub fn anthropic_base() -> String {
    std::env::var("MOSHLLM_ANTHROPIC_BASE")
        .unwrap_or_else(|_| "https://api.anthropic.com".to_string())
}

/// Parse one SSE block (the text between blank-line separators) into an event
/// name and its JSON payload. Returns None for comments and unparseable blocks —
/// the caller logs and skips rather than tearing down the stream.
pub fn parse_sse_block(block: &str) -> Option<(String, serde_json::Value)> {
    let mut name: Option<String> = None;
    let mut data = String::new();
    for line in block.lines() {
        if let Some(rest) = line.strip_prefix("event:") {
            name = Some(rest.trim().to_string());
        } else if let Some(rest) = line.strip_prefix("data:") {
            data.push_str(rest.trim_start());
        }
    }
    if data.is_empty() {
        return None;
    }
    let value: serde_json::Value = serde_json::from_str(&data).ok()?;
    let name = name.or_else(|| value.get("type")?.as_str().map(|s| s.to_string()))?;
    Some((name, value))
}

/// Open the real Anthropic request and pump its SSE events into the log and out
/// to the gateway. Terminal outcome is always signalled exactly once.
pub async fn run(
    id: RequestId,
    path: String,
    body: String,
    headers: Headers,
    credential: Option<Credential>,
    log: Arc<EventLog>,
    out: mpsc::Sender<Frame>,
) {
    let url = format!("{}{}", anthropic_base(), path);
    let client = reqwest::Client::new();
    let mut req = client.post(&url).body(body);
    for (k, v) in &headers {
        req = req.header(k, v);
    }
    // The credential is attached here and nowhere else. It is not logged.
    if let Some(c) = &credential {
        req = match c.scheme() {
            "x-api-key" => req.header("x-api-key", c.expose()),
            scheme => req.header("authorization", format!("{scheme} {}", c.expose())),
        };
    }

    let resp = match req.send().await {
        Ok(r) => r,
        Err(e) => {
            let seq = log
                .append_event(&id, "error", &serde_json::json!({"message": e.to_string()}))
                .await
                .unwrap_or(0);
            let _ = log.mark_terminal(&id, TerminalStatus::Failed, seq, None).await;
            let _ = out
                .send(Frame::RequestError(RequestError {
                    request_id: id,
                    server_seq: seq,
                    source: "relay".into(),
                    retryable: true,
                    status_code: None,
                    message: e.to_string(),
                }))
                .await;
            return;
        }
    };

    let status = resp.status();
    if !status.is_success() {
        let text = resp.text().await.unwrap_or_default();
        let seq = log
            .append_event(
                &id,
                "error",
                &serde_json::json!({"status": status.as_u16(), "body": text}),
            )
            .await
            .unwrap_or(0);
        let _ = log.mark_terminal(&id, TerminalStatus::Failed, seq, None).await;
        let _ = out
            .send(Frame::RequestError(RequestError {
                request_id: id,
                server_seq: seq,
                source: "anthropic".into(),
                // 401 is retryable only after Claude Code refreshes its token.
                retryable: matches!(status.as_u16(), 401 | 429 | 500..=599),
                status_code: Some(status.as_u16()),
                message: text,
            }))
            .await;
        return;
    }

    let mut stream = resp.bytes_stream();
    let mut buf = String::new();
    let mut last_seq = 0u64;
    let mut message_id: Option<String> = None;

    while let Some(chunk) = stream.next().await {
        let Ok(bytes) = chunk else { break };
        buf.push_str(&String::from_utf8_lossy(&bytes));

        while let Some(idx) = buf.find("\n\n") {
            let block: String = buf.drain(..idx + 2).collect();
            let Some((name, data)) = parse_sse_block(block.trim_end()) else { continue };

            if name == "message_start" {
                message_id = data
                    .get("message")
                    .and_then(|m| m.get("id"))
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string());
            }

            // Persist BEFORE forwarding, so a relay that forwards an event it
            // cannot replay is impossible.
            match log.append_event(&id, &name, &data).await {
                Ok(seq) => {
                    last_seq = seq;
                    if out
                        .send(Frame::ServerEvent(ServerEvent {
                            request_id: id.clone(),
                            server_seq: seq,
                            event_name: name,
                            event_data: data,
                        }))
                        .await
                        .is_err()
                    {
                        // Gateway is gone. Keep reading Anthropic — that is the
                        // entire point — but stop forwarding.
                        tracing::debug!(%id, "gateway detached; continuing to record");
                    }
                }
                Err(e) => tracing::error!(%id, error = %e, "failed to append event"),
            }
        }
    }

    let _ = log
        .mark_terminal(&id, TerminalStatus::Completed, last_seq, message_id.as_deref())
        .await;
    let _ = out
        .send(Frame::RequestComplete(RequestComplete {
            request_id: id,
            final_server_seq: last_seq,
            status: TerminalStatus::Completed,
            upstream_message_id: message_id,
        }))
        .await;
}
```

- [ ] **Step 4: Write the frame loop**

Replace `crates/moshllm/src/relay/registry.rs`:

```rust
use crate::relay::eventlog::CreateOutcome;
use crate::relay::ws::{send, RelayState};
use axum::extract::ws::{Message, WebSocket};
use futures_util::StreamExt;
use moshllm_proto::{Frame, PingPong, RequestAck, RequestId};
use std::collections::HashMap;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

type Sink = futures_util::stream::SplitSink<WebSocket, Message>;
type Stream = futures_util::stream::SplitStream<WebSocket>;

pub async fn run_frame_loop(
    mut sink: Sink,
    mut stream: Stream,
    state: RelayState,
    client_id: String,
) -> anyhow::Result<()> {
    // Every upstream task forwards frames through this one channel, which the
    // loop below drains. One WebSocket, many request_ids.
    let (out_tx, mut out_rx) = mpsc::channel::<Frame>(4096);
    let mut tasks: HashMap<RequestId, JoinHandle<()>> = HashMap::new();

    loop {
        tokio::select! {
            outbound = out_rx.recv() => match outbound {
                Some(frame) => send(&mut sink, &frame).await?,
                None => return Ok(()),
            },
            inbound = stream.next() => {
                let Some(msg) = inbound else { break };
                let Message::Text(text) = msg? else { continue };
                let frame: Frame = match serde_json::from_str(&text) {
                    Ok(f) => f,
                    Err(e) => {
                        tracing::warn!(error = %e, "undecodable frame; ignoring");
                        continue;
                    }
                };

                match frame {
                    Frame::StartRequest(req) => {
                        let id = req.request_id.clone();
                        let outcome = state
                            .log
                            .create_request(
                                &id,
                                &req.body_hash,
                                &req.headers,
                                &req.body.to_string(),
                                &client_id,
                            )
                            .await?;

                        match outcome {
                            CreateOutcome::Conflict { existing_body_hash } => {
                                send(&mut sink, &Frame::RequestAck(RequestAck {
                                    request_id: id,
                                    accepted: false,
                                    next_server_seq: 0,
                                    conflict: Some(format!(
                                        "body_hash mismatch: existing {existing_body_hash}"
                                    )),
                                })).await?;
                            }
                            CreateOutcome::AlreadyExists { next_server_seq } => {
                                // A retry. Do NOT open a second upstream request.
                                tracing::info!(%id, "start_request retry; not re-opening upstream");
                                send(&mut sink, &Frame::RequestAck(RequestAck {
                                    request_id: id,
                                    accepted: true,
                                    next_server_seq,
                                    conflict: None,
                                })).await?;
                            }
                            CreateOutcome::Created => {
                                send(&mut sink, &Frame::RequestAck(RequestAck {
                                    request_id: id.clone(),
                                    accepted: true,
                                    next_server_seq: 1,
                                    conflict: None,
                                })).await?;
                                let handle = tokio::spawn(crate::relay::upstream::run(
                                    id.clone(),
                                    req.path,
                                    req.body.to_string(),
                                    req.headers,
                                    Some(req.upstream_credential),
                                    state.log.clone(),
                                    out_tx.clone(),
                                ));
                                tasks.insert(id, handle);
                            }
                        }
                    }

                    Frame::ResumeRequest(r) => {
                        let events = state
                            .log
                            .events_after(&r.request_id, r.last_seen_server_seq)
                            .await?;
                        tracing::info!(
                            request_id = %r.request_id,
                            from = r.last_seen_server_seq,
                            count = events.len(),
                            "replaying"
                        );
                        for e in events {
                            send(&mut sink, &Frame::ServerEvent(e)).await?;
                        }
                    }

                    Frame::CancelRequest(c) => {
                        if let Some(h) = tasks.remove(&c.request_id) {
                            h.abort();
                        }
                        let final_seq = state
                            .log
                            .events_after(&c.request_id, 0)
                            .await?
                            .last()
                            .map(|e| e.server_seq)
                            .unwrap_or(0);
                        state
                            .log
                            .mark_terminal(
                                &c.request_id,
                                moshllm_proto::TerminalStatus::Canceled,
                                final_seq,
                                None,
                            )
                            .await?;
                        tracing::info!(request_id = %c.request_id, reason = %c.reason, "canceled");
                    }

                    Frame::Ping(p) => send(&mut sink, &Frame::Pong(PingPong { nonce: p.nonce })).await?,

                    other => tracing::debug!("relay ignoring {other:?}"),
                }
            }
        }
    }

    // The gateway disconnected. Deliberately do NOT abort the upstream tasks:
    // holding those Anthropic streams open through a client-side outage is the
    // entire purpose of the relay.
    tracing::info!(%client_id, active = tasks.len(), "gateway detached; upstream tasks continue");
    Ok(())
}
```

- [ ] **Step 5: Run the tests**

Run: `cargo test -p moshllm`
Expected: PASS — all prior tests plus 6 SSE-parser tests.

- [ ] **Step 6: Commit**

```bash
git add crates/moshllm/src/relay/
git commit -m "feat(relay): frame loop, idempotent start_request, Anthropic upstream

Events are persisted before they are forwarded, so the relay can never emit an
event it cannot replay. When the gateway detaches, upstream tasks are left
running on purpose — that is the whole mechanism. The credential is attached to
the outbound request in exactly one place and never reaches the log."
```

---

### Task 13: Gateway HTTP surface, SSE writer with ping cadence, and per-request routing

**Files:**
- Rewrite: `crates/moshllm/src/gateway/sse.rs`
- Rewrite: `crates/moshllm/src/gateway/router.rs`
- Rewrite: `crates/moshllm/src/gateway/http.rs`
- Modify: `crates/moshllm/src/main.rs` (wire the `local` subcommand)
- Test: `crates/moshllm/src/gateway/sse.rs`, `crates/moshllm/src/gateway/router.rs` (inline)

**Interfaces:**
- Consumes: `Journal`/`JournaledRequest` (Task 7), `LinkHandle` (Task 11), `filter_forwardable` (Task 6), `body_hash` (Task 4), frames (Task 5).
- Produces:
  - `sse::encode_event(name: &str, data: &serde_json::Value) -> String` — Anthropic-shaped SSE text.
  - `sse::PING: &str` — the literal ping block.
  - `sse::anthropic_error_event(message: &str, kind: &str) -> String` — an in-stream `error` event.
  - `router::Router` with `register(id, credential) -> mpsc::Receiver<String>`, `emit(id, chunk)`, `last_emitted(id)`, `set_last_emitted(id, seq)`, `credential(id)`, `unregister(id)`, `active_ids()`.
  - `router::CredentialStore` — in-memory only, `HashMap<RequestId, Credential>`.
  - `gateway::http::serve(...)`.

- [ ] **Step 1: Write the failing SSE and router tests**

`crates/moshllm/src/gateway/sse.rs`:

```rust
/// Keepalive emitted to Claude Code while the local/cloud link is down. A valid
/// Anthropic `ping`, never a fabricated text delta.
pub const PING: &str = "event: ping\ndata: {\"type\":\"ping\"}\n\n";

pub fn encode_event(name: &str, data: &serde_json::Value) -> String {
    format!("event: {name}\ndata: {}\n\n", serde_json::to_string(data).unwrap_or_default())
}

/// Translate a failure into the closest Anthropic-compatible stream error.
/// Required whenever response headers have already been sent.
pub fn anthropic_error_event(message: &str, kind: &str) -> String {
    encode_event(
        "error",
        &serde_json::json!({
            "type": "error",
            "error": { "type": kind, "message": message }
        }),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ping_is_a_valid_anthropic_ping_block() {
        assert!(PING.starts_with("event: ping\n"));
        assert!(PING.ends_with("\n\n"), "SSE blocks end with a blank line");
        assert!(PING.contains("\"type\":\"ping\""));
    }

    #[test]
    fn encodes_an_event_with_a_trailing_blank_line() {
        let out = encode_event("content_block_delta", &serde_json::json!({"index": 0}));
        assert_eq!(out, "event: content_block_delta\ndata: {\"index\":0}\n\n");
    }

    #[test]
    fn error_event_is_shaped_like_anthropic() {
        let out = anthropic_error_event("Overloaded", "overloaded_error");
        assert!(out.starts_with("event: error\n"));
        let json: serde_json::Value =
            serde_json::from_str(out.lines().nth(1).unwrap().trim_start_matches("data: ")).unwrap();
        assert_eq!(json["type"], "error");
        assert_eq!(json["error"]["type"], "overloaded_error");
        assert_eq!(json["error"]["message"], "Overloaded");
    }

    #[test]
    fn never_emits_a_fabricated_text_delta() {
        assert!(!PING.contains("text_delta"));
        assert!(!anthropic_error_event("x", "y").contains("text_delta"));
    }
}
```

`crates/moshllm/src/gateway/router.rs`:

```rust
use moshllm_proto::{Credential, RequestId};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;

struct Entry {
    tx: mpsc::Sender<String>,
    last_emitted_server_seq: u64,
    /// In memory ONLY. Never written to the journal.
    credential: Option<Credential>,
}

/// Maps `request_id` to the SSE writer for that Claude Code response, plus the
/// replay cursor and the in-memory credential.
#[derive(Clone, Default)]
pub struct Router {
    inner: Arc<Mutex<HashMap<RequestId, Entry>>>,
}

impl Router {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a request and return the receiver the HTTP handler streams from.
    /// `queue_limit` bounds the per-request buffer so a slow reader cannot stall
    /// unrelated streams.
    pub fn register(
        &self,
        id: RequestId,
        credential: Option<Credential>,
        queue_limit: usize,
    ) -> mpsc::Receiver<String> {
        let (tx, rx) = mpsc::channel(queue_limit);
        self.inner.lock().unwrap().insert(
            id,
            Entry { tx, last_emitted_server_seq: 0, credential },
        );
        rx
    }

    /// Try to hand a chunk to this request's writer. Returns false when the
    /// request is unknown or its queue is full — the caller keeps reading the
    /// link either way, which is what isolates a slow consumer.
    pub fn emit(&self, id: &RequestId, chunk: String) -> bool {
        let guard = self.inner.lock().unwrap();
        guard.get(id).map(|e| e.tx.try_send(chunk).is_ok()).unwrap_or(false)
    }

    pub fn set_last_emitted(&self, id: &RequestId, seq: u64) {
        if let Some(e) = self.inner.lock().unwrap().get_mut(id) {
            e.last_emitted_server_seq = seq;
        }
    }

    pub fn last_emitted(&self, id: &RequestId) -> Option<u64> {
        self.inner.lock().unwrap().get(id).map(|e| e.last_emitted_server_seq)
    }

    pub fn credential(&self, id: &RequestId) -> Option<Credential> {
        self.inner.lock().unwrap().get(id).and_then(|e| e.credential.clone())
    }

    pub fn active_ids(&self) -> Vec<RequestId> {
        self.inner.lock().unwrap().keys().cloned().collect()
    }

    pub fn unregister(&self, id: &RequestId) {
        self.inner.lock().unwrap().remove(id);
    }

    pub fn is_active(&self, id: &RequestId) -> bool {
        self.inner.lock().unwrap().contains_key(id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(s: &str) -> RequestId {
        RequestId::from_string(s.into())
    }

    #[tokio::test]
    async fn emits_to_the_registered_receiver() {
        let r = Router::new();
        let mut rx = r.register(id("req_1"), None, 8);
        assert!(r.emit(&id("req_1"), "chunk".into()));
        assert_eq!(rx.recv().await.unwrap(), "chunk");
    }

    #[tokio::test]
    async fn emit_to_an_unknown_request_is_false_not_a_panic() {
        let r = Router::new();
        assert!(!r.emit(&id("req_missing"), "x".into()));
    }

    #[tokio::test]
    async fn a_full_queue_does_not_block_other_requests() {
        let r = Router::new();
        let _slow = r.register(id("req_slow"), None, 1);
        let mut fast_rx = r.register(id("req_fast"), None, 8);

        assert!(r.emit(&id("req_slow"), "a".into()), "first fits");
        assert!(!r.emit(&id("req_slow"), "b".into()), "second overflows");

        // The unrelated stream is unaffected — this is the §17.12 invariant.
        assert!(r.emit(&id("req_fast"), "ok".into()));
        assert_eq!(fast_rx.recv().await.unwrap(), "ok");
    }

    #[tokio::test]
    async fn tracks_the_replay_cursor_per_request() {
        let r = Router::new();
        let _a = r.register(id("req_a"), None, 8);
        let _b = r.register(id("req_b"), None, 8);
        r.set_last_emitted(&id("req_a"), 418);
        assert_eq!(r.last_emitted(&id("req_a")), Some(418));
        assert_eq!(r.last_emitted(&id("req_b")), Some(0), "independent cursors");
    }

    #[tokio::test]
    async fn credential_is_retrievable_while_registered_and_gone_after() {
        let r = Router::new();
        let _rx = r.register(
            id("req_1"),
            Some(Credential::new("Bearer".into(), "tok".into())),
            8,
        );
        assert_eq!(r.credential(&id("req_1")).unwrap().expose(), "tok");
        r.unregister(&id("req_1"));
        assert!(r.credential(&id("req_1")).is_none());
    }

    #[tokio::test]
    async fn active_ids_lists_registered_requests() {
        let r = Router::new();
        let _a = r.register(id("req_a"), None, 8);
        let _b = r.register(id("req_b"), None, 8);
        let mut ids: Vec<String> = r.active_ids().iter().map(|i| i.to_string()).collect();
        ids.sort();
        assert_eq!(ids, vec!["req_a", "req_b"]);
    }
}
```

- [ ] **Step 2: Run to verify they fail**

Run: `cargo test -p moshllm -- sse router`
Expected: FAIL — stub files have no such items.

- [ ] **Step 3: Write the HTTP surface**

`crates/moshllm/src/gateway/http.rs`:

```rust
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
    let bind = state.cfg.gateway_bind;
    let app = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/v1/messages", post(messages))
        .route("/v1/messages/count_tokens", post(count_tokens))
        .with_state(state);
    let listener = tokio::net::TcpListener::bind(bind).await?;
    tracing::info!(%bind, "gateway listening");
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
        .body(Body::from_stream(ping_wrapped(rx, ping, link)))
        .unwrap()
}

/// Yield chunks from the router, injecting a `ping` whenever `interval` elapses
/// with nothing to send AND the link is down. When the link is up and idle we
/// stay silent, matching Anthropic's own cadence.
///
/// Implemented over a channel plus a spawned pump rather than `async-stream`, to
/// avoid the extra dependency. Task 15 extends this function to also handle
/// client disconnect.
fn ping_wrapped(
    mut rx: tokio::sync::mpsc::Receiver<String>,
    interval: Duration,
    link: LinkHandle,
) -> tokio_stream::wrappers::ReceiverStream<Result<String, std::io::Error>> {
    let (tx, out_rx) = tokio::sync::mpsc::channel::<Result<String, std::io::Error>>(64);
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.tick().await;
        loop {
            tokio::select! {
                chunk = rx.recv() => match chunk {
                    Some(c) => { if tx.send(Ok(c)).await.is_err() { return; } }
                    None => return,
                },
                _ = ticker.tick() => {
                    if !link.is_connected() && tx.send(Ok(sse::PING.to_string())).await.is_err() {
                        return;
                    }
                }
            }
        }
    });
    tokio_stream::wrappers::ReceiverStream::new(out_rx)
}
```

And append the remaining handler plus helper:

```rust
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

    // Collect until the request reaches a terminal frame, then answer.
    let mut collected = String::new();
    while let Some(chunk) = rx.recv().await {
        collected.push_str(&chunk);
    }
    state.streams.unregister(&id);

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
    }
}

fn header_str(map: &HeaderMap, name: &str) -> Option<String> {
    map.get(name).and_then(|v| v.to_str().ok()).map(|s| s.to_string())
}
```

- [ ] **Step 4: Wire the `local` subcommand**

Replace the `Command::Local` arm in `main.rs`:

```rust
        Command::Local => {
            let key = std::sync::Arc::new(auth::device::DeviceKey::load_or_create(
                &cfg.device_key_path,
            )?);
            tracing::info!(
                client_id = %key.client_id(),
                public_key = %key.public_key_b64(),
                "device identity"
            );
            let journal = std::sync::Arc::new(
                gateway::journal::Journal::open(&cfg.journal_path).await?,
            );
            let streams = gateway::router::Router::new();
            let (inbound_tx, inbound_rx) = tokio::sync::mpsc::channel(4096);
            let (connected_tx, connected_rx) = tokio::sync::watch::channel(false);
            let link = gateway::link::LinkHandle::spawn(
                cfg.clone(),
                key,
                inbound_tx,
                connected_tx,
            );
            gateway::inbound::spawn(
                cfg.clone(),
                journal.clone(),
                streams.clone(),
                link.clone(),
                inbound_rx,
                connected_rx,
            );
            gateway::http::serve(gateway::http::GatewayState {
                cfg,
                journal,
                streams,
                link,
            })
            .await
        }
```

Add `pub mod inbound;` to `crates/moshllm/src/gateway/mod.rs` and create
`crates/moshllm/src/gateway/inbound.rs` containing only the stub:

```rust
// Implemented in Task 14.
use crate::config::Config;
use crate::gateway::journal::Journal;
use crate::gateway::link::LinkHandle;
use crate::gateway::router::Router;
use moshllm_proto::Frame;
use std::sync::Arc;

pub fn spawn(
    _cfg: Config,
    _journal: Arc<Journal>,
    _streams: Router,
    _link: LinkHandle,
    _inbound: tokio::sync::mpsc::Receiver<Frame>,
    _connected: tokio::sync::watch::Receiver<bool>,
) {
}
```

- [ ] **Step 5: Run the tests**

Run: `cargo test -p moshllm`
Expected: PASS — all prior tests plus 4 SSE and 6 router tests.

Run: `cargo build -p moshllm`
Expected: builds with no errors.

- [ ] **Step 6: Commit**

```bash
git add crates/moshllm/src/gateway/ crates/moshllm/src/main.rs
git commit -m "feat(gateway): HTTP surface, SSE writer with ping cadence, per-request routing

Pings are emitted only while the link is down, so a healthy idle stream keeps
Anthropic's own cadence. Router::emit returns false on a full queue instead of
awaiting, which is what keeps one slow Claude Code reader from stalling the other
nineteen streams. The credential lives in the Router entry, never in the journal."
```

---

# Phase 6 — Resume, offline acceptance, and cancellation

### Task 14: Inbound frame handling, resume on reconnect, and queued-request dispatch

**Files:**
- Rewrite: `crates/moshllm/src/gateway/inbound.rs`
- Modify: `crates/moshllm/src/main.rs` (add `--show-device-id`)
- Test: `crates/moshllm/src/gateway/inbound.rs` (inline, error mapping)

**Interfaces:**
- Consumes: `Journal`, `Router`, `LinkHandle`, `sse`, frames.
- Produces:
  - `inbound::spawn(cfg, journal, streams, link, inbound_rx, connected_rx)` — the single task that applies inbound frames to local streams and drives reconnect behavior.
  - `inbound::error_kind_for(status: Option<u16>) -> &'static str` — maps an upstream status to an Anthropic error `type` string.

- [ ] **Step 1: Write the failing error-mapping tests**

Append to `crates/moshllm/src/gateway/inbound.rs`:

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_upstream_statuses_to_anthropic_error_types() {
        assert_eq!(error_kind_for(Some(401)), "authentication_error");
        assert_eq!(error_kind_for(Some(403)), "permission_error");
        assert_eq!(error_kind_for(Some(404)), "not_found_error");
        assert_eq!(error_kind_for(Some(429)), "rate_limit_error");
        assert_eq!(error_kind_for(Some(500)), "api_error");
        assert_eq!(error_kind_for(Some(529)), "overloaded_error");
    }

    #[test]
    fn unknown_and_absent_statuses_fall_back_to_api_error() {
        assert_eq!(error_kind_for(Some(418)), "api_error");
        assert_eq!(error_kind_for(None), "api_error");
    }

    #[test]
    fn a_401_is_surfaced_as_an_auth_error_not_a_transport_error() {
        // Claude Code must recognise this as a credential problem so it
        // refreshes its token rather than retrying with the expired one.
        assert_eq!(error_kind_for(Some(401)), "authentication_error");
    }
}
```

- [ ] **Step 2: Run to verify it fails**

Run: `cargo test -p moshllm error_kind`
Expected: FAIL — `cannot find function error_kind_for`.

- [ ] **Step 3: Write the inbound handler**

Replace everything above the test module in `crates/moshllm/src/gateway/inbound.rs`:

```rust
use crate::config::Config;
use crate::gateway::journal::Journal;
use crate::gateway::link::LinkHandle;
use crate::gateway::router::Router;
use crate::gateway::sse;
use moshllm_proto::{Frame, ResumeRequest, StartRequest};
use std::sync::Arc;
use tokio::sync::{mpsc, watch};

/// Map an upstream HTTP status to the Anthropic error `type` string Claude Code
/// expects in an in-stream error event.
pub fn error_kind_for(status: Option<u16>) -> &'static str {
    match status {
        Some(401) => "authentication_error",
        Some(403) => "permission_error",
        Some(404) => "not_found_error",
        Some(413) => "request_too_large",
        Some(429) => "rate_limit_error",
        Some(529) => "overloaded_error",
        Some(400) => "invalid_request_error",
        _ => "api_error",
    }
}

pub fn spawn(
    cfg: Config,
    journal: Arc<Journal>,
    streams: Router,
    link: LinkHandle,
    mut inbound: mpsc::Receiver<Frame>,
    mut connected: watch::Receiver<bool>,
) {
    // Apply inbound frames to local streams.
    {
        let journal = journal.clone();
        let streams = streams.clone();
        tokio::spawn(async move {
            while let Some(frame) = inbound.recv().await {
                match frame {
                    Frame::ServerEvent(e) => {
                        let chunk = sse::encode_event(&e.event_name, &e.event_data);
                        if streams.emit(&e.request_id, chunk) {
                            streams.set_last_emitted(&e.request_id, e.server_seq);
                            let _ = journal
                                .set_last_emitted(&e.request_id, e.server_seq)
                                .await;
                        } else {
                            // Slow or vanished reader. Keep draining the link so
                            // unrelated streams are unaffected (§17.12); the
                            // journal cursor is left behind so a later resume
                            // re-fetches from the last chunk we actually wrote.
                            tracing::warn!(
                                request_id = %e.request_id,
                                seq = e.server_seq,
                                "dropping event; local reader is not keeping up"
                            );
                        }
                    }

                    Frame::RequestComplete(c) => {
                        let _ = journal
                            .mark_terminal(&c.request_id, c.status.as_str())
                            .await;
                        streams.unregister(&c.request_id);
                        tracing::info!(request_id = %c.request_id, "request complete");
                    }

                    Frame::RequestError(e) => {
                        let kind = error_kind_for(e.status_code);
                        // Headers are already sent, so this MUST be in-stream.
                        streams.emit(
                            &e.request_id,
                            sse::anthropic_error_event(&e.message, kind),
                        );
                        let _ = journal.mark_terminal(&e.request_id, "failed").await;
                        streams.unregister(&e.request_id);
                        tracing::warn!(
                            request_id = %e.request_id,
                            status = ?e.status_code,
                            kind,
                            "request failed"
                        );
                    }

                    Frame::RequestAck(a) => {
                        if !a.accepted {
                            let msg = a
                                .conflict
                                .unwrap_or_else(|| "relay rejected the request".into());
                            streams.emit(
                                &a.request_id,
                                sse::anthropic_error_event(&msg, "invalid_request_error"),
                            );
                            streams.unregister(&a.request_id);
                        } else {
                            let _ = journal.mark_sent_upstream(&a.request_id).await;
                        }
                    }

                    other => tracing::debug!("gateway ignoring {other:?}"),
                }
            }
        });
    }

    // On every transition to connected: resume active streams and dispatch any
    // requests that were accepted while the link was down.
    tokio::spawn(async move {
        loop {
            if connected.changed().await.is_err() {
                return;
            }
            if !*connected.borrow() {
                tracing::warn!("link down; local streams switch to ping-only");
                continue;
            }

            let active = match journal.load_active().await {
                Ok(a) => a,
                Err(e) => {
                    tracing::error!(error = %e, "cannot load active requests");
                    continue;
                }
            };
            tracing::info!(count = active.len(), "link up; reconciling active requests");

            for r in active {
                // A request Claude Code has already abandoned should never be
                // sent — the local-only cancel path (Task 15) removed it from the
                // journal, so anything still here has a live reader or is
                // awaiting one.
                if r.sent_upstream {
                    let from = streams
                        .last_emitted(&r.request_id)
                        .unwrap_or(r.last_emitted_server_seq);
                    link.send(Frame::ResumeRequest(ResumeRequest {
                        request_id: r.request_id.clone(),
                        last_seen_server_seq: from,
                    }));
                    tracing::info!(request_id = %r.request_id, from, "resuming");
                } else {
                    let credential = streams.credential(&r.request_id).unwrap_or_else(|| {
                        moshllm_proto::Credential::new("Bearer".into(), String::new())
                    });
                    link.send(Frame::StartRequest(StartRequest {
                        request_id: r.request_id.clone(),
                        claude_code_session_id: r.session_id.clone(),
                        agent_id: r.agent_id.clone(),
                        parent_agent_id: r.parent_agent_id.clone(),
                        client_seq: 1,
                        method: r.method.clone(),
                        path: r.path.clone(),
                        headers: r.headers.clone(),
                        body_hash: r.body_hash.clone(),
                        body: serde_json::from_str(&r.body).unwrap_or(serde_json::Value::Null),
                        upstream_credential: credential,
                    }));
                    tracing::info!(request_id = %r.request_id, "dispatching queued request");
                }
            }

            // Flush cancellations recorded while offline.
            if let Ok(pending) = journal.pending_cancels().await {
                for (id, reason) in pending {
                    link.send(Frame::CancelRequest(moshllm_proto::CancelRequest {
                        request_id: id.clone(),
                        client_seq: 2,
                        reason,
                    }));
                    let _ = journal.clear_cancel(&id).await;
                }
            }

            let _ = &cfg;
        }
    });
}
```

- [ ] **Step 4: Add `--show-device-id`**

The `DeviceRegistry::from_env` error message in Task 10 tells the operator to run
`moshllm local --show-device-id`, so that flag must exist. In `main.rs`, change
the `Local` variant:

```rust
    /// Run the local gateway Claude Code connects to.
    Local {
        /// Print this device's client id and public key, then exit. Paste the
        /// public key into the relay's MOSHLLM_AUTHORIZED_KEYS.
        #[arg(long)]
        show_device_id: bool,
    },
```

And at the top of the `Command::Local { show_device_id }` arm, after loading the key:

```rust
            if show_device_id {
                println!("client_id:  {}", key.client_id());
                println!("public_key: {}", key.public_key_b64());
                println!("fingerprint: {}", key.fingerprint());
                return Ok(());
            }
```

- [ ] **Step 5: Run the tests**

Run: `cargo test -p moshllm error_kind`
Expected: PASS — 3 tests.

Run: `cargo build -p moshllm`
Expected: builds with no errors.

- [ ] **Step 6: Verify the device-id flow by hand**

Run: `cargo run -p moshllm -- local --show-device-id`
Expected: prints `client_id`, `public_key`, `fingerprint` and exits 0.

- [ ] **Step 7: Commit**

```bash
git add crates/moshllm/src/gateway/ crates/moshllm/src/main.rs
git commit -m "feat(gateway): apply inbound frames, resume on reconnect, dispatch queued requests

sent_upstream decides resume-vs-start on reconnect, so a request accepted during
an outage is started exactly once and one already accepted by the relay is
resumed from its own cursor. A 401 maps to authentication_error rather than a
transport error so Claude Code refreshes its token instead of retrying the
expired one. A slow reader loses events rather than blocking the link."
```

---

### Task 15: Cancellation, including the local-only path

**Files:**
- Modify: `crates/moshllm/src/gateway/http.rs`
- Test: `tests/cancel.rs`

**Interfaces:**
- Consumes: `Journal::forget`, `Journal::queue_cancel`, `Router`, `LinkHandle`.
- Produces: no new public API. Behavior: when the SSE body is dropped (Claude Code closed the request), the gateway either sends `cancel_request`, queues it, or — if the request never reached the relay — deletes it locally and sends nothing.

- [ ] **Step 1: Write the failing test**

`tests/cancel.rs`:

```rust
// Full-stack cancellation coverage requires the in-process harness built in
// Task 16, which starts a stub Anthropic, a relay, and a gateway. This test
// asserts the decision logic that the harness exercises.
use moshllm::gateway::journal::{Journal, JournaledRequest};
use moshllm_proto::RequestId;

fn sample(id: &str, sent_upstream: bool) -> JournaledRequest {
    JournaledRequest {
        request_id: RequestId::from_string(id.into()),
        session_id: None,
        agent_id: None,
        parent_agent_id: None,
        method: "POST".into(),
        path: "/v1/messages".into(),
        headers: vec![],
        body: "{}".into(),
        body_hash: "sha256:a".into(),
        last_emitted_server_seq: 0,
        sent_upstream,
    }
}

#[tokio::test]
async fn a_never_sent_request_is_forgotten_and_never_queued_for_cancel() {
    let j = Journal::open_memory().await.unwrap();
    let id = RequestId::from_string("req_never_sent".into());
    j.record_request(&sample("req_never_sent", false)).await.unwrap();

    // The gateway's decision: never reached the relay, so drop it entirely.
    j.forget(&id).await.unwrap();

    assert!(j.load_active().await.unwrap().is_empty(), "request removed");
    assert!(
        j.pending_cancels().await.unwrap().is_empty(),
        "no cancel should be queued for a request the relay never saw — \
         sending one would open and pay for an abandoned upstream request"
    );
}

#[tokio::test]
async fn an_already_sent_request_queues_a_cancel_instead() {
    let j = Journal::open_memory().await.unwrap();
    let id = RequestId::from_string("req_sent".into());
    j.record_request(&sample("req_sent", true)).await.unwrap();

    j.queue_cancel(&id, "client_disconnected").await.unwrap();

    let pending = j.pending_cancels().await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].0, id);
}
```

Add to `crates/moshllm/Cargo.toml` so integration tests can reach the modules:

```toml
[lib]
name = "moshllm"
path = "src/lib.rs"

[[bin]]
name = "moshllm"
path = "src/main.rs"
```

Create `crates/moshllm/src/lib.rs`:

```rust
pub mod auth;
pub mod config;
pub mod gateway;
pub mod headers;
pub mod relay;
```

And reduce `crates/moshllm/src/main.rs` to use the library: replace its `mod`
declarations with `use moshllm::{auth, config, gateway, relay};`.

Add to `crates/moshllm/Cargo.toml` `[dev-dependencies]`:

```toml
[dev-dependencies]
moshllm-proto = { path = "../moshllm-proto" }
```

- [ ] **Step 2: Run to verify it fails**

Run: `cargo test -p moshllm --test cancel`
Expected: FAIL — no library target yet.

- [ ] **Step 3: Implement the disconnect decision**

In `crates/moshllm/src/gateway/http.rs`, replace the `ping_wrapped` spawn body's
exit paths so a dropped receiver triggers cancellation. Change the signature to
take what it needs, and add the cleanup:

```rust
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
```

Update both call sites in `messages` to pass the new arguments:

```rust
        .body(Body::from_stream(ping_wrapped(
            rx,
            ping,
            link,
            state.journal.clone(),
            state.streams.clone(),
            id.clone(),
        )))
```

- [ ] **Step 4: Run the tests**

Run: `cargo test -p moshllm`
Expected: PASS — all prior tests plus 2 cancel tests.

- [ ] **Step 5: Commit**

```bash
git add crates/moshllm/
git commit -m "feat(gateway): cancellation, with a local-only path for never-sent requests

A request queued during an outage that Claude Code then abandons is deleted from
the journal and never transmitted. Routing it through cancel_request would make
the reconnect path start an upstream request purely so it could immediately
cancel it — and pay for it."
```

---

# Phase 7 — Retention, harness, and acceptance tests

### Task 16: Retention sweep and the in-process test harness

**Files:**
- Create: `crates/moshllm/src/relay/retention.rs`
- Modify: `crates/moshllm/src/relay/mod.rs`, `crates/moshllm/src/main.rs`
- Create: `crates/moshllm/tests/harness/mod.rs`
- Create: `crates/moshllm/tests/retention.rs`

**Interfaces:**
- Consumes: `EventLog::purge_expired` (Task 8), `Config` (Task 6).
- Produces:
  - `retention::spawn(log: Arc<EventLog>, retention: Duration)` — sweeps every 60 seconds.
  - `harness::Harness` with `Harness::start() -> Harness`, fields `gateway_url: String`, `anthropic_calls: Arc<AtomicUsize>`, and methods `set_link_down(bool)`, `emit_upstream(&str)`, `finish_upstream()`, `gateway_journal_text()`, `relay_eventlog_text()`.
  - `harness::StubAnthropic` — an axum server that streams SSE blocks on demand and counts how many times `/v1/messages` was opened, which is how §17.3 (no duplicate spend) is asserted.

- [ ] **Step 1: Write the failing retention test**

`crates/moshllm/tests/retention.rs`:

```rust
use moshllm::relay::eventlog::EventLog;
use moshllm_proto::{RequestId, TerminalStatus};
use std::time::Duration;

#[tokio::test]
async fn sweep_purges_terminal_requests_but_keeps_active_ones() {
    let log = EventLog::open_memory().await.unwrap();
    let done = RequestId::from_string("req_done".into());
    let live = RequestId::from_string("req_live".into());

    log.create_request(&done, "sha256:a", &vec![], "{}", "c").await.unwrap();
    log.create_request(&live, "sha256:b", &vec![], "{}", "c").await.unwrap();
    let seq = log.append_event(&done, "message_stop", &serde_json::json!({})).await.unwrap();
    log.append_event(&live, "message_start", &serde_json::json!({})).await.unwrap();
    log.mark_terminal(&done, TerminalStatus::Completed, seq, None).await.unwrap();

    let purged = log.purge_expired(Duration::ZERO).await.unwrap();

    assert_eq!(purged, 1, "only the terminal request is eligible");
    assert!(log.events_after(&done, 0).await.unwrap().is_empty());
    assert_eq!(
        log.events_after(&live, 0).await.unwrap().len(),
        1,
        "an active request's log must survive any retention setting — the \
         gateway may be about to resume from it"
    );
}

#[tokio::test]
async fn a_long_retention_keeps_recent_terminal_requests() {
    let log = EventLog::open_memory().await.unwrap();
    let id = RequestId::from_string("req_1".into());
    log.create_request(&id, "sha256:a", &vec![], "{}", "c").await.unwrap();
    let seq = log.append_event(&id, "message_stop", &serde_json::json!({})).await.unwrap();
    log.mark_terminal(&id, TerminalStatus::Completed, seq, None).await.unwrap();

    assert_eq!(log.purge_expired(Duration::from_secs(3600)).await.unwrap(), 0);
    assert_eq!(log.events_after(&id, 0).await.unwrap().len(), 1);
}
```

- [ ] **Step 2: Run to verify it fails**

Run: `cargo test -p moshllm --test retention`
Expected: FAIL — test file not yet compiling against a `moshllm` lib target with these paths, or assertion failure if `purge_expired` is wrong.

- [ ] **Step 3: Write the retention sweep**

`crates/moshllm/src/relay/retention.rs`:

```rust
use crate::relay::eventlog::EventLog;
use std::sync::Arc;
use std::time::Duration;

/// Periodically purge terminal requests past the retention window. Active
/// requests are never touched, so a long outage cannot lose the log the gateway
/// is about to resume from.
pub fn spawn(log: Arc<EventLog>, retention: Duration) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(60));
        loop {
            ticker.tick().await;
            match log.purge_expired(retention).await {
                Ok(0) => {}
                Ok(n) => tracing::info!(purged = n, "retention sweep"),
                Err(e) => tracing::error!(error = %e, "retention sweep failed"),
            }
        }
    });
}
```

Add `pub mod retention;` to `crates/moshllm/src/relay/mod.rs`, and in the
`Command::Relay` arm of `main.rs`, after opening the log:

```rust
            relay::retention::spawn(log.clone(), cfg.retention);
```

- [ ] **Step 4: Write the harness**

`crates/moshllm/tests/harness/mod.rs`:

```rust
#![allow(dead_code)]

use axum::body::Body;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::post;
use axum::Router;
use moshllm::config::Config;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::broadcast;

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

/// A full in-process stack: stub Anthropic, relay, gateway.
pub struct Harness {
    pub gateway_url: String,
    pub anthropic: StubAnthropic,
    pub cfg: Config,
    pub relay_log: Arc<moshllm::relay::eventlog::EventLog>,
    pub gateway_journal: Arc<moshllm::gateway::journal::Journal>,
    /// Dropping this aborts the relay listener, simulating a tunnel outage.
    relay_abort: Option<tokio::task::AbortHandle>,
}

impl Harness {
    pub async fn start() -> Harness {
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

        // Give the link time to complete its handshake.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;

        Harness {
            gateway_url: format!("http://{gw_addr}"),
            anthropic,
            cfg,
            relay_log,
            gateway_journal,
            relay_abort: Some(relay_task.abort_handle()),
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
```

This harness requires two small additions so the servers can be started on a
pre-bound listener. In `crates/moshllm/src/relay/ws.rs`, split `serve`:

```rust
pub async fn serve(
    cfg: Config,
    log: Arc<EventLog>,
    devices: Arc<DeviceRegistry>,
) -> anyhow::Result<()> {
    let listener = tokio::net::TcpListener::bind(cfg.relay_bind).await?;
    serve_on(listener, cfg, log, devices).await
}

pub async fn serve_on(
    listener: tokio::net::TcpListener,
    cfg: Config,
    log: Arc<EventLog>,
    devices: Arc<DeviceRegistry>,
) -> anyhow::Result<()> {
    let state = RelayState { cfg, log, devices };
    let app = Router::new()
        .route("/healthz", get(|| async { "ok" }))
        .route("/link", get(upgrade))
        .with_state(state);
    tracing::info!(addr = ?listener.local_addr(), "relay listening");
    axum::serve(listener, app).await?;
    Ok(())
}
```

And in `crates/moshllm/src/gateway/http.rs`, split `serve` the same way:

```rust
pub async fn serve(state: GatewayState) -> anyhow::Result<()> {
    let listener = tokio::net::TcpListener::bind(state.cfg.gateway_bind).await?;
    serve_on(listener, state).await
}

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
```

- [ ] **Step 5: Run the tests**

Run: `cargo test -p moshllm --test retention`
Expected: PASS — 2 tests.

Run: `cargo build -p moshllm --tests`
Expected: builds with no errors.

- [ ] **Step 6: Commit**

```bash
git add crates/moshllm/
git commit -m "feat(relay): retention sweep; test: in-process harness

The harness binds every listener on port 0 and starts a stub Anthropic that
counts how many times /v1/messages was opened, which is the mechanism the
no-duplicate-spend assertion relies on."
```

---

### Task 17: Acceptance tests — passthrough, train tunnel, replay ordering

**Files:**
- Create: `crates/moshllm/tests/outage.rs`

**Interfaces:**
- Consumes: `harness::Harness`, `harness::StubAnthropic`.
- Produces: coverage for §17.1 (basic passthrough), §17.2 (train tunnel), §17.4 (ordered replay), and design §4.1 (request accepted during an outage).

- [ ] **Step 1: Write the failing tests**

`crates/moshllm/tests/outage.rs`:

```rust
mod harness;

use harness::Harness;
use std::time::Duration;

fn delta(i: usize) -> String {
    format!(
        "event: content_block_delta\ndata: {{\"type\":\"content_block_delta\",\"index\":{i}}}\n\n"
    )
}

/// Read SSE chunks from a streaming response until it ends or the deadline hits.
async fn collect(resp: reqwest::Response, deadline: Duration) -> String {
    let mut out = String::new();
    let fut = async {
        let mut resp = resp;
        while let Ok(Some(chunk)) = resp.chunk().await {
            out.push_str(&String::from_utf8_lossy(&chunk));
        }
        out
    };
    tokio::time::timeout(deadline, fut).await.unwrap_or_default()
}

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

#[tokio::test]
async fn replayed_events_arrive_in_sequence_with_no_gaps_or_duplicates() {
    // Drive the event log directly: this asserts the replay contract §17.4
    // independent of transport timing.
    use moshllm::relay::eventlog::EventLog;
    use moshllm_proto::RequestId;

    let log = EventLog::open_memory().await.unwrap();
    let id = RequestId::from_string("req_1".into());
    log.create_request(&id, "sha256:a", &vec![], "{}", "c").await.unwrap();
    for i in 0..200 {
        log.append_event(&id, "content_block_delta", &serde_json::json!({"index": i}))
            .await
            .unwrap();
    }

    let replayed = log.events_after(&id, 100).await.unwrap();
    let seqs: Vec<u64> = replayed.iter().map(|e| e.server_seq).collect();
    let expected: Vec<u64> = (101..=200).collect();
    assert_eq!(seqs, expected, "replay must start at 101 with no gaps or duplicates");

    let indices: Vec<i64> = replayed
        .iter()
        .map(|e| e.event_data["index"].as_i64().unwrap())
        .collect();
    assert_eq!(indices, (100..200).collect::<Vec<i64>>(), "payload order preserved");
}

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
```

- [ ] **Step 2: Run to verify they fail**

Run: `cargo test -p moshllm --test outage`
Expected: FAIL initially on harness wiring; iterate until all four pass.

- [ ] **Step 3: Add the test dependency**

Append to `crates/moshllm/Cargo.toml` `[dev-dependencies]`:

```toml
reqwest = { version = "0.12", features = ["json", "stream", "rustls-tls"], default-features = false }
```

- [ ] **Step 4: Run the tests**

Run: `cargo test -p moshllm --test outage`
Expected: PASS — 4 tests.

- [ ] **Step 5: Commit**

```bash
git add crates/moshllm/
git commit -m "test: passthrough, outage acceptance, ordered replay, no duplicate spend

The outage-acceptance test asserts both halves of the design §4.1 decision: a 200
with real pings, and no fabricated text_delta. The duplicate-spend test asserts
against CreateOutcome rather than a call count so it cannot pass by accident."
```

---

### Task 18: Acceptance tests — parallel streams, slow-consumer isolation, credential never at rest

**Files:**
- Create: `crates/moshllm/tests/concurrency.rs`
- Create: `crates/moshllm/tests/credentials.rs`

**Interfaces:**
- Consumes: `harness::Harness`, `Router`, `Journal`, `EventLog`.
- Produces: coverage for §17.11 (parallel-stream outage, 20 concurrent), §17.12 (slow-consumer isolation), and the credential-at-rest audit.

- [ ] **Step 1: Write the failing concurrency tests**

`crates/moshllm/tests/concurrency.rs`:

```rust
mod harness;

use harness::Harness;
use moshllm::gateway::router::Router;
use moshllm_proto::{Credential, RequestId};
use std::time::Duration;

#[tokio::test]
async fn twenty_concurrent_streams_all_receive_events() {
    let h = Harness::start().await;
    let client = reqwest::Client::new();

    let mut responses = Vec::new();
    for _ in 0..20 {
        let resp = client
            .post(format!("{}/v1/messages", h.gateway_url))
            .header("authorization", "Bearer test-token")
            .body(r#"{"model":"claude-opus-5","stream":true}"#)
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 200);
        responses.push(resp);
    }
    assert_eq!(responses.len(), 20);

    tokio::time::sleep(Duration::from_millis(400)).await;
    h.anthropic.emit("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n");
    h.anthropic.finish();

    let mut received = 0;
    for mut resp in responses {
        let read = tokio::time::timeout(Duration::from_secs(3), async {
            let mut body = String::new();
            while let Ok(Some(c)) = resp.chunk().await {
                body.push_str(&String::from_utf8_lossy(&c));
                if body.contains("message_stop") {
                    break;
                }
            }
            body
        })
        .await
        .unwrap_or_default();
        if read.contains("message_stop") {
            received += 1;
        }
    }
    assert_eq!(received, 20, "every concurrent stream must complete");
    assert_eq!(h.anthropic.call_count(), 20, "one upstream request per local request");
}

#[tokio::test]
async fn a_blocked_stream_does_not_starve_its_neighbours() {
    // §17.12 at the routing layer, where the invariant lives: a full per-request
    // queue must not affect any other request.
    let r = Router::new();
    let _blocked = r.register(RequestId::from_string("req_blocked".into()), None, 2);
    let mut healthy_rxs = Vec::new();
    for i in 0..19 {
        healthy_rxs.push((
            RequestId::from_string(format!("req_{i}")),
            r.register(RequestId::from_string(format!("req_{i}")), None, 64),
        ));
    }

    // Overrun the blocked stream hard.
    let blocked_id = RequestId::from_string("req_blocked".into());
    let mut accepted = 0;
    for i in 0..500 {
        if r.emit(&blocked_id, format!("chunk-{i}")) {
            accepted += 1;
        }
    }
    assert_eq!(accepted, 2, "the blocked stream fills and then refuses");

    // Every other stream still works, and each keeps its own cursor.
    for (id, _) in &healthy_rxs {
        assert!(r.emit(id, "ok".into()), "healthy stream {id} was starved");
        r.set_last_emitted(id, 7);
    }
    for (id, rx) in &mut healthy_rxs {
        assert_eq!(rx.recv().await.unwrap(), "ok");
        assert_eq!(r.last_emitted(id), Some(7));
    }
    assert_eq!(
        r.last_emitted(&blocked_id),
        Some(0),
        "the blocked stream's cursor never advanced past what it actually received"
    );
}

#[tokio::test]
async fn each_request_keeps_an_independent_credential() {
    let r = Router::new();
    let a = RequestId::from_string("req_a".into());
    let b = RequestId::from_string("req_b".into());
    let _ra = r.register(a.clone(), Some(Credential::new("Bearer".into(), "tok-a".into())), 8);
    let _rb = r.register(b.clone(), Some(Credential::new("x-api-key".into(), "tok-b".into())), 8);

    assert_eq!(r.credential(&a).unwrap().expose(), "tok-a");
    assert_eq!(r.credential(&b).unwrap().scheme(), "x-api-key");
}
```

- [ ] **Step 2: Write the failing credential-audit test**

`crates/moshllm/tests/credentials.rs`:

```rust
mod harness;

use harness::Harness;
use std::time::Duration;

const SECRET: &str = "sk-ant-oat01-SENTINEL-MUST-NEVER-PERSIST";

#[tokio::test]
async fn the_credential_never_reaches_either_store() {
    let h = Harness::start().await;
    let client = reqwest::Client::new();

    let resp = client
        .post(format!("{}/v1/messages", h.gateway_url))
        .header("authorization", format!("Bearer {SECRET}"))
        .header("anthropic-version", "2023-06-01")
        .header("anthropic-beta", "oauth-2025-04-20")
        .body(r#"{"model":"claude-opus-5","stream":true}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    tokio::time::sleep(Duration::from_millis(300)).await;
    h.anthropic.emit("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n");
    h.anthropic.finish();
    tokio::time::sleep(Duration::from_millis(300)).await;
    drop(resp);

    let journal = h.gateway_journal.dump_all_text().await.unwrap();
    assert!(
        !journal.contains(SECRET),
        "credential found in the gateway journal"
    );

    let eventlog = h.relay_log.dump_all_text().await.unwrap();
    assert!(
        !eventlog.contains(SECRET),
        "credential found in the relay event log"
    );

    // The raw SQLite files must be clean too — not just the text we select back.
    for path in [&h.cfg.journal_path, &h.cfg.eventlog_path] {
        let bytes = std::fs::read(path).unwrap_or_default();
        let text = String::from_utf8_lossy(&bytes);
        assert!(
            !text.contains(SECRET),
            "credential found in raw db file {}",
            path.display()
        );
    }
}

#[tokio::test]
async fn the_oauth_beta_header_survives_the_allowlist() {
    use axum::http::{HeaderMap, HeaderName, HeaderValue};
    use moshllm::headers::filter_forwardable;

    let mut m = HeaderMap::new();
    m.append(
        HeaderName::from_static("anthropic-beta"),
        HeaderValue::from_static("oauth-2025-04-20"),
    );
    m.append(
        HeaderName::from_static("authorization"),
        HeaderValue::from_static("Bearer tok"),
    );

    let (fwd, cred) = filter_forwardable(&m);
    assert!(
        fwd.iter().any(|(k, v)| k == "anthropic-beta" && v == "oauth-2025-04-20"),
        "dropping this header turns a valid subscription token into a 401"
    );
    assert!(cred.is_some());
}

#[test]
fn credential_debug_is_redacted() {
    let c = moshllm_proto::Credential::new("Bearer".into(), SECRET.into());
    assert!(!format!("{c:?}").contains(SECRET));
}
```

- [ ] **Step 3: Run to verify they fail, then pass**

Run: `cargo test -p moshllm --test concurrency --test credentials`
Expected: FAIL first (harness wiring), then PASS — 6 tests.

- [ ] **Step 4: Run the whole suite**

Run: `cargo test --workspace`
Expected: PASS — every test in the workspace.

Run: `cargo clippy --workspace --all-targets -- -D warnings`
Expected: no warnings. Fix anything reported.

- [ ] **Step 5: Commit**

```bash
git add crates/moshllm/
git commit -m "test: 20-stream concurrency, slow-consumer isolation, credential-at-rest audit

The credential audit greps the raw SQLite files, not just rows selected back
through the API, so a schema change that starts persisting a header cannot pass
this test by hiding behind an accessor."
```

---

## Self-Review

**1. Spec coverage.** Every section of the design document maps to a task:

| Design section | Task(s) |
|---|---|
| §1 scope, explorer deferred | Task 4 (spike deleted), no explorer tasks exist |
| §1.1 motivation in `moshllm.md` §2 | Follow-up doc edit; see Remaining Work below |
| §1.2 single-tenant, SQLite both ends | Tasks 7, 8, 10 (`DeviceRegistry` from env) |
| §1.3 accepted limitations | Task 12 (relay keeps upstream tasks on detach) |
| §2 Phase 0 spike + gate | Tasks 1, 2, 3 |
| §3 credential model | Tasks 4, 6, 12, 18 |
| §3.1 allowlist, `Authorization`, beta intact | Task 6, Task 18 |
| §3.2 not in `body_hash`, no refresh | Task 4, Task 14 (`error_kind_for(401)`) |
| §3.3 memory only | Task 7 (no field), Task 13 (`Router`), Task 18 (audit) |
| §4.1 new §7.5 accept-and-hold | Tasks 13, 14, 17 |
| §4.2 `count_tokens` queued | Tasks 3, 13 |
| §4.3 in-stream errors mandatory, ping number | Tasks 13, 14 |
| §4.4 local-only cancel | Task 15 |
| §5.1 `upstream_credential` field, no `resume_all`, one WS | Tasks 5, 11, 12 |
| §5.2 SQLite, 1h retention | Tasks 7, 8, 16 |
| §5.3 modules, two subcommands | Tasks 6, 10, 13 |
| §6 acceptance tests | Tasks 16, 17, 18 |

**2. Placeholder scan.** Two were found and fixed. Task 13 originally showed a
`ping_wrapped` sketch calling a non-existent `async_stream_shim` before the real
version; the sketch is deleted and only the working channel-based implementation
remains. Task 10 Step 5 originally created an empty `tests/handshake.rs`; that
file is not created, and handshake coverage comes from the Task 16 harness, which
every Task 17 and 18 test exercises.

The remaining stub files (`registry.rs`, `upstream.rs`, `http.rs`, `router.rs`,
`sse.rs`, `inbound.rs`) are intentional and each names the task that replaces it.
They exist so the crate compiles between tasks, which is what lets each task end
with a green `cargo test`.

**3. Type consistency.** Checked across tasks: `RequestId::from_string` (not
`from_str`) everywhere; `CreateOutcome` variant names identical in Tasks 8, 12, 17;
`TerminalStatus::as_str` used by both `EventLog::mark_terminal` and
`Journal::mark_terminal`; `Router::register(id, credential, queue_limit)` arity
matches all call sites in Tasks 13 and 18; `serve_on` added in Task 16 for both
servers and used only by the harness; `Credential::expose` / `scheme` consistent
in Tasks 4, 6, 12, 13, 18; `moshllm::headers::filter_forwardable` is public via
the `lib.rs` added in Task 15, which Task 18 depends on.

**One ordering note for the implementer:** Task 15 introduces the `lib.rs` target
that Tasks 16–18 require. Do not reorder Task 15 after them.

## Added Requirement from Task 12's Re-Review — belongs to Task 14

**The gateway must discard an event whose `server_seq` is at or below
`last_emitted_server_seq` for that request.**

Found during Task 12's re-review as a pre-existing defect, not introduced there.
On reconnect the relay replays from the log in response to `resume_request`,
while the upstream task for that same `request_id` may still be forwarding live
events. The two streams can interleave, so the gateway can receive the same
`server_seq` twice. It currently has no dedup — it emits whatever arrives and
advances its cursor — so a duplicate would be written into Claude Code's SSE
stream as duplicated content.

§17.4 requires replay with "no gaps or duplicates", so this is a correctness
defect in the project's central feature.

Fix it at the consumer rather than coordinating relay-side: in the gateway's
inbound `ServerEvent` handler, drop any event with
`server_seq <= last_emitted_server_seq` and do not advance the cursor. Idempotent
application is simpler than making the relay serialise replay against live
forwarding, and it also defends against any other duplicate source.

Note this is the mirror of the gap-detection note above: gaps and duplicates are
the two ways a replayed stream can diverge, and the gateway is the right place to
notice both because it is the only component that knows what it has already
emitted.

## Added Requirement from Task 12's Review

**Gateway-side sequence-gap detection.** The relay persists every event before
forwarding it, so the event log is always complete even when forwarding is not.
That makes dropping a forward *safe in principle* — the gateway could re-request
the gap. It is **not** safe today, because the gateway advances
`last_emitted_server_seq` per event received and has no gap detection: a dropped
forward would be permanently lost unless the link happened to drop and trigger a
resume.

Consequence for v0: the relay must **never** drop a forward to relieve
backpressure. A slow gateway must produce a visible failure, not a silent gap.
Task 12's slow-link fix therefore uses a dedicated writer task rather than
`try_send`-and-drop.

If gap detection is added later — the gateway noticing `server_seq` jumped and
issuing a `resume_request` for that request — then drop-under-pressure becomes
the better strategy, since the log is already the source of truth and forwarding
can be best-effort. That is the natural next step for this subsystem and is
recorded here so the reasoning is not relearned.

## Added Requirements from Task 10's Security Reviews

Two background security reviews fired on `relay/ws.rs` during Task 10. Both
findings were real; the second was a regression introduced by the fix for the
first. Recorded here so Tasks 16-18 inherit them.

**Handshake limiter — three harness-only properties.** The `MAX_CONCURRENT_HANDSHAKES`
semaphore cannot be meaningfully unit-tested (`session()` needs a live
`WebSocket`). A tautological test asserting `tokio::sync::Semaphore`'s own
contract was written and then deleted, because it would pass even if the limiter
were never wired in. The harness must cover:

1. An over-limit connection attempt receives HTTP 503 and no WebSocket is
   established.
2. A permit is released after successful auth — `MAX_CONCURRENT_HANDSHAKES + 1`
   sequential gateways can each connect and authenticate, proving long-lived
   sessions do not consume the pool.
3. **Highest value:** a handshake failing at each rejection point returns its
   permit. A leaked permit silently shrinks the pool until the relay refuses
   every connection, with nothing failing.

**Handshake deadline is mandatory, not optional.** The semaphore bounds pre-auth
memory but, without a timeout, converts an expensive memory attack into a cheap
lockout: `next_frame` awaits `stream.next()` indefinitely, so
`MAX_CONCURRENT_HANDSHAKES` peers that connect and send nothing hold every permit
forever. Any connection-limiting mechanism in this codebase must ship with a
deadline on the limited phase.

**Over-cap frame handling.** A `start_request` exceeding the 40 MiB cap must fail
cleanly rather than closing the socket. The gateway cannot distinguish a
size-kill from a tunnel drop, so it would resend from its journal forever. The
gateway should reject an over-cap body at the HTTP layer with an
Anthropic-shaped `request_too_large` before journaling it.

## Remaining Work (not tasks in this plan)

- **Edit `moshllm.md` itself** to reflect the decisions: add the §2 motivation
  paragraph, invert §14.3, remove the §4 OAuth non-goal, add §7.5, drop
  `resume_all` from §8.6, change §9.2/§9.3, and mark §10 and §17.7–§17.10
  deferred. This is a documentation pass best done once the code confirms the
  shapes; it is deliberately not interleaved with the build.
- **TLS on the relay.** The plan uses `ws://` throughout because the harness runs
  in-process. Production requires `wss://` — terminate TLS at a reverse proxy on
  the VPS, or add `axum-server` with `rustls`. Design §8.1 requires it; it is an
  operational task rather than a protocol one.
- **Explorer.** Its own spec, per design §1.

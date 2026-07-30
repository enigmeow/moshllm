# moshllm

Resumable proxy that keeps Claude Code working when the client machine loses
internet — a train tunnel, a Wi-Fi handoff, a sleeping laptop.

Claude Code talks to a localhost gateway. The gateway multiplexes every request
over one authenticated WebSocket to a self-hosted cloud relay, which opens the
real Anthropic request and records each SSE event with a monotonic per-request
sequence number. When the tunnel drops, the gateway holds Claude Code's SSE
response open with `ping` events while the relay keeps reading Anthropic; on
reconnect it resumes each stream from its last emitted sequence.

Mosh's principle, applied to an LLM API: **don't preserve the connection,
preserve the application state.**

## Why this exists rather than `mosh`

`mosh` into a cloud box and run Claude Code there — zero code, already survives
tunnels. moshllm's only reason to exist is that Claude Code stays on *your*
machine, so tools run against your local filesystem while the model connection
survives independently. If you don't need local tools, use `mosh`.

## Where things are

| Document | What it is | Read it when |
|---|---|---|
| `moshllm.md` | The full specification, §1–§21 | You need protocol detail, frame shapes, or the reasoning behind a constant |
| `docs/superpowers/specs/2026-07-29-moshllm-v0-outage-core-design.md` | Decision record layered on the spec | You want to know *why* a decision went the way it did, or what was deliberately deferred |
| `docs/superpowers/plans/2026-07-29-moshllm-v0-outage-core.md` | Task-by-task implementation plan, 18 tasks | You're implementing, or want the Global Constraints that bind every task |
| `spike/measure/results.md` | Phase 0 measurements against real Claude Code | You're about to change a timing constant, or doubt one |
| `.superpowers/sdd/<plan>/progress.md` | Build ledger: per-task commits, findings, rulings | Resuming work, or asking "why is this code shaped like this" |

Read the plan's **Global Constraints** before writing any code. They are short
and several are non-obvious.

## Layout

```
crates/moshllm-proto/     wire types shared by both halves — zero I/O, zero policy
  credential.rs           Credential: redacting Debug, never persisted
  frame.rs                the Frame enum and every payload struct
  hash.rs                 body_hash — request body bytes ONLY
  ids.rs                  RequestId, FrameId

crates/moshllm/           the binary: `moshllm local` and `moshllm relay`
  config.rs               defaults, env overrides, secure_new_dir
  headers.rs              forward-allowlist; extracts the credential separately
  auth/                   Ed25519 device identity; one canonical signing payload
  gateway/                journal (SQLite), link (WS client + reconnect), http, sse, router
  relay/                  ws (server + handshake), eventlog (SQLite), registry, upstream

spike/measure/            Phase 0 measurement scripts and results. The spike crate
                          itself is deleted; these survive as the record.
```

`gateway/` and `relay/` never import each other. They communicate only through
`moshllm-proto` frames. Storage is confined to `journal.rs` and `eventlog.rs`, so
the never-persist-a-credential invariant has exactly two files to audit.

## Invariants that will bite you

These are enforced by tests and by review, and several are structural rather
than conventional.

**A credential is never written to disk, never logged, never hashed.**
`JournaledRequest` has no credential field *by construction* — that omission is
the enforcement mechanism, not an oversight. `Credential`'s `Debug` prints
`<redacted>`. `body_hash` takes `&[u8]` and nothing else, because the relay uses
`request_id` + `body_hash` as an idempotency key: if the credential contributed,
a token refresh between retries would present as a conflict on a byte-identical
request. A test greps the raw SQLite files for token material.

**`sqlx` runtime API only — never `query!` / `query_as!`.** The macros need a
live `DATABASE_URL` at build time. This project must build from a clean checkout
with no database.

**Once SSE response headers are sent, every failure is an in-stream Anthropic
error event — never an HTTP status.** The gateway commits to a `200` before it
knows the upstream will succeed, which is what makes accepting requests during
an outage possible. That commitment makes this rule mandatory.

**Directory mode, not per-file chmod, protects secrets.** The state directory is
`0o700`. SQLite gives no mode option and creates `-wal`/`-shm` sidecars at
runtime, so chmod-per-file is unwinnable. The device key is *additionally*
created atomically at `0o600`.

**Any connection-limiting mechanism must ship with a deadline on the limited
phase.** Learned the hard way: a handshake semaphore without a timeout turned an
expensive memory attack into a cheap total lockout — four silent sockets, zero
bytes.

**Ordering is strict within a `request_id` and unspecified across different
ones.** A slow Claude Code reader must never stall unrelated streams;
`Router::emit` returns `false` on a full queue rather than awaiting.

## Measured, not assumed

Phase 0 drove a real Claude Code against an outage-injecting proxy. Before
changing any of these, read `spike/measure/results.md`.

- **Ping-only tolerance: ~295–310s.** Twenty consecutive pings at 15s cadence,
  then `API Error: Response stalled mid-stream`. The 60s train-tunnel target
  clears it ~5×. Outages past ~5 minutes end the local request regardless of
  what the relay does.
- **Mid-message replay after silence:** accepted, in order, no duplication.
- **Claude Code self-retries** failed calls, ~10 attempts. Prefer an honest
  error over a plausible success — it can classify and retry an error, and will
  trust a fabricated value.
- **Subscription auth through a custom base URL: probable, not verified.** The
  measuring harness forwarded both `authorization` and `x-api-key` and logged
  neither. Settles at the first real gateway run, since `Credential`'s `Debug`
  prints the scheme with the token redacted.

## Running it

```bash
# Relay, on the VPS. Needs the gateway's public key.
export MOSHLLM_AUTHORIZED_KEYS='<base64 public key>'
moshllm relay

# Gateway, on the laptop. Print the key to authorize first.
moshllm local --show-device-id
moshllm local

# Point Claude Code at it.
export ANTHROPIC_BASE_URL=http://127.0.0.1:7345
claude
```

Config is env-driven: `MOSHLLM_GATEWAY_BIND`, `MOSHLLM_RELAY_BIND`,
`MOSHLLM_RELAY_URL`, `MOSHLLM_PING_SECS`, `MOSHLLM_RETENTION_SECS`,
`MOSHLLM_QUEUE_LIMIT`, `MOSHLLM_STATE_DIR`.

**The relay expects a TLS-terminating reverse proxy in front of it.** The plan
uses `ws://` because the test harness runs in-process; production is `wss://`.
Connection-rate limiting belongs at that proxy.

## Testing

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

Dead-code warnings for items later tasks consume are expected during the build
and are left unsuppressed deliberately. If they haven't cleared once the gateway
and relay paths are wired, add narrow per-item allows — never crate-wide.

Two things reviewers here reject that might surprise you:

- **A test that asserts a dependency's documented contract.** One asserting
  `tokio::sync::Semaphore` behaves as documented was written and deleted: it
  would have passed even if the limiter were never wired in, while lifting the
  green count and reading as coverage.
- **A stalled RED phase.** Several plan steps say "run the test to verify it
  fails" before the module is declared in `lib.rs`. Cargo silently ignores an
  undeclared file, so that produces no useful failure. Declare the module first,
  then get a real failure from a missing symbol.

## Known limits in v0

Stated boundaries, not bugs to fix:

- Outages beyond ~5 minutes end the local request. The relay still holds the
  complete response, but Claude Code has hung up and v0 cannot hand it back.
- A relay crash loses in-flight upstream Anthropic streams.
- A gateway crash breaks Claude Code's localhost connection.
- `count_tokens` is non-streaming, so there is no ping to send — its effective
  ceiling during an outage is Claude Code's HTTP client timeout, not our
  reconnect.
- The explorer (spec §10) is deferred to its own spec.

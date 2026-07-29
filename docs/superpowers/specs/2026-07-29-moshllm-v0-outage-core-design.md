# moshllm v0: outage-survival core — design decisions

Date: 2026-07-29
Status: approved for planning
Base document: [`moshllm.md`](../../../moshllm.md)

This document does not restate `moshllm.md`. It records the decisions that change
it, and defines the scope of v0. Where a section number appears below, it refers
to `moshllm.md` and the decision supersedes what that section currently says.

---

## 1. Scope of v0

v0 is the **outage-survival core only**: local gateway, cloud relay, resumable
WebSocket protocol, durable event log, ordered replay.

The Wireshark-style explorer moves out of v0 into its own later spec. It shares
only the SQLite journal with the core and carries none of the protocol risk, but
it accounts for roughly 40% of the base document. Deferred: §10 in full, the
explorer bullets in §16.1, and acceptance tests §17.7–§17.10.

### 1.1 Motivation to state explicitly (§2)

§2 must name the alternative moshllm has to beat: **`mosh` into a cloud host and
run Claude Code there.** That requires zero code and already survives tunnels.

moshllm's reason to exist is that Claude Code stays on the laptop, so tools run
against the *local* filesystem, while the model connection survives independently
of local connectivity. Without this stated, the architecture reads as unmotivated
complexity.

### 1.2 Deployment model

**Single-tenant, self-hosted.** One relay, owned by the operator, serving that
operator's devices.

Consequences: no account model, no tenant isolation, no per-account concurrency
limits, no multi-tenant data-handling obligations. SQLite is sufficient on both
ends (see §5). Device identity remains per-device (§8.2), so multi-device support
later is additive rather than a redesign.

### 1.3 Accepted limitations

Stated plainly rather than hedged:

- **Relay crash (§13.3)** loses in-flight upstream Anthropic streams. v0 cannot
  resume an Anthropic connection held by a dead process.
- **Local gateway crash (§13.4)** breaks Claude Code's localhost connection.

Both are supervised-process problems, not protocol problems. Addressing either
would expand v0 without improving the train-tunnel case.

---

## 2. Phase 0: spike before durable code

Every load-bearing assumption in the design is currently untested, and three of
them can invalidate the architecture. Phase 0 is a throwaway single-process fake
proxy that injects outages — no relay, no protocol, no persistence.

It answers:

1. **How long does Claude Code tolerate a local SSE stream emitting only `ping`
   events?** (§18, first open question.) If the answer is short, the tunnel case
   is unsolved and the design changes before anything is built.
2. **Does Claude Code accept a stream that goes silent and then resumes
   mid-message with replayed events?**
3. **What does Claude Code do with a slow or failed `count_tokens`** — retry,
   proceed, or abort the session?

The measured value from (1) becomes the default ping cadence (§4.3). The answer
to (3) determines whether the `count_tokens` decision in §4.2 holds.

Phase 0 produces no code that ships.

---

## 3. Credential model

**§14.3 is inverted: the relay holds no Anthropic credential.**

Claude Code's credential arrives on each request, travels inside the encrypted
tunnel in the `start_request` frame, is attached to the upstream call, and is then
discarded. This supports subscription (Pro/Max) OAuth and API keys through the
same path, because both are per-request headers rather than relay state.

### 3.1 Changes to the base document

- **§4** — remove the non-goal "Do not support claude.ai subscription/OAuth
  passthrough in v0." It is a v0 goal.
- **§5** — the header allowlist gains `Authorization`. `anthropic-beta` values are
  forwarded **intact**; Claude Code's `oauth-2025-04-20` flag rides in that header
  and dropping it turns a valid token into a 401.
- **§9.1, §9.2** — credential material is redacted **at write time**, not at
  display time. The cloud event log is the durable replay source and must never
  contain a token. Same for the local journal.
- **§18** — the open question "Can the relay safely support user-provided
  Anthropic API keys without storing them long term?" is answered: yes, because
  they are never stored at all.

### 3.2 Two silent-failure hazards

**The credential must not contribute to `body_hash`.** §7.3 makes `start_request`
idempotent on `request_id` + `body_hash` and rejects a hash mismatch as a
conflict. If the credential were part of the hash, a token refresh between the
original attempt and a retry would produce a spurious conflict on a request that
is byte-identical in every way that matters. Hash the request body only.

**The gateway must not attempt token refresh.** Claude Code owns the OAuth flow.
On a `401` the only correct behavior is to surface an Anthropic-compatible stream
error and let Claude Code refresh and retry. Keeping the token lifecycle where it
already works is the main reason passthrough is simpler than relay-held
credentials.

### 3.3 Credential storage

Credentials live **in process memory only**, keyed by `request_id`. Never written
to disk in any form.

This falls out of §13.4 rather than fighting it: if the gateway process dies,
Claude Code's localhost connection breaks and any queued request is already dead.
There is nothing worth persisting, so there is no encrypted-credential-at-rest
problem to solve.

### 3.4 Operator-visible properties

Neither changes the design; both should be documented so they are not discovered
mid-outage.

- **TLS terminates at the relay.** The relay decrypts and opens a fresh connection
  to Anthropic, so the credential exists in memory on a host that is not the
  laptop. Compromising the relay host means compromising the credential.
- **Anthropic observes the relay's IP**, not the laptop's. A subscription
  credential whose requests originate from a datacenter address may be subject to
  anti-abuse heuristics.

---

## 4. Request lifecycle additions

### 4.1 New §7.5 — request accepted during an outage

Chosen behavior: **accept and hold open.** A new `/v1/messages` arriving while the
tunnel is down is admitted rather than rejected, so the local half of the agentic
loop keeps making progress.

1. Claude Code POSTs `/v1/messages`; the tunnel is down.
2. The gateway assigns `request_id`, computes `body_hash`, and journals the request
   body and allowlisted headers. The credential is held in memory only (§3.3).
3. The gateway returns `200` plus SSE response headers **immediately** and begins
   the ping cadence. Tool results are already present in the request body; the
   local work is complete and needs nothing from the network.
4. On reconnect the gateway sends `start_request` with the journaled body and the
   in-memory credential, then proceeds per §7.1.
5. If the relay answers `request_error` with `401`, the gateway translates it into
   an Anthropic-compatible stream error and closes the response. Claude Code
   refreshes its token and retries with a new `request_id`.

**Accepted cost:** the gateway commits to a `200` before knowing the upstream will
succeed. This is what makes §4.3 mandatory.

### 4.2 `count_tokens` during an outage

Queued with the same semantics as `/v1/messages`: journal, hold, send on
reconnect. This keeps one consistent behavior across endpoints rather than two.

**Mechanical limitation.** `count_tokens` is non-streaming, so there is no `ping`
event available and "hold open" is just a slow HTTP response. Its effective
ceiling is Claude Code's HTTP client timeout, not the gateway's reconnect: a short
outage likely survives, a long one likely does not, regardless of gateway
behavior. It cannot block other streams — each request has its own `request_id`
and queue per §6.4 — but Claude Code may serialize itself if it awaits the count
before posting the next message.

Phase 0 question (3) measures this. If Claude Code treats a `count_tokens` failure
as fatal, revisit with a local tokenizer estimate.

### 4.3 §11 becomes mandatory, not advisory

**Once response headers are sent, every subsequent failure must be expressed as an
in-stream Anthropic-compatible error event, never an HTTP status.** §11 currently
phrases this as a preference. Given §4.1, it is a correctness requirement.

**The ping cadence needs a number.** Default 15 seconds, configurable, validated
against Phase 0 question (1).

### 4.4 Addition to §7.4 — local cancellation of a queued request

If Claude Code cancels a request that was queued during an outage and never
reached the relay, the cancellation is **purely local**: drop it from the journal
and never send `start_request`.

The base document routes all cancellations through the relay, which would open —
and pay for — an upstream request the user had already abandoned.

---

## 5. Protocol and persistence deltas

### 5.1 Frames

- **`start_request` gains an explicit `upstream_credential` field**, rather than
  carrying the token inside the `headers` map. A named field makes redaction a
  structural property ("never persist this field") instead of string-matching a
  header name in several places and eventually missing one. Excluded from
  `body_hash`; never journaled; never logged.
- **`resume_request` carries no credential.** On resume the relay already holds an
  open upstream connection.
- **`resume_all` is dropped from v0.** Shipping it alongside `resume_request` means
  two reconnect code paths, and reconnect is where a bug corrupts a stream.
  Twenty small frames on reconnect costs nothing measurable. It stays reserved in
  the protocol document.
- **One WebSocket, not a pool** — answering §18's final open question. Many
  `request_id`s multiplexed over a single connection per §8.1. A pool is an
  optimization for unmeasured load.
- **§8.3 stands: no per-frame signing.** The reasoning in the base document is
  correct; TLS plus Ed25519 session auth is sufficient for this trust model.
- **§8.2 stands: Ed25519 challenge/response.** Per-device identity, no long-lived
  bearer token in normal operation, and multi-device support later is additive.

### 5.2 Storage

**SQLite on both ends.** §9.2 hedges toward Postgres for production, but
single-tenant self-hosted has no production to scale to. One process and one file
means no database to operate on the relay host — and §16.2's "horizontal relay
scaling can wait" caveat disappears rather than being deferred.

**Retention drops to 1 hour, configurable** (from §9.3's 24 hours). Precisely:
active requests retain their event log until terminal status; completed, canceled,
and failed request logs are purged 1 hour after reaching that status.

The longer default primarily served the explorer's debugging use case, which is
deferred — replay needs the log only until a request completes. These logs contain
prompts and source code residing on a remote host, so the shorter default is the
safer one; raise it via config when debugging reconnect behavior.

**Ordering semantics are unchanged.** Strict within a `request_id`, no cross-request
guarantee, per §8.5 and §6.4.

### 5.3 Modules

Shared protocol-frame crate; gateway; relay. One binary with subcommands
`moshllm local` and `moshllm relay`. The explorer module is absent from v0.

---

## 6. Acceptance tests for v0

**Retained from §17:** §17.1 basic passthrough, §17.2 train-tunnel simulation,
§17.3 no duplicate upstream spend, §17.4 ordered replay, §17.5 tool-use pause,
§17.6 auth handshake, §17.11 parallel-stream outage, §17.12 slow-consumer
isolation. The 20-concurrent-stream target in §16.1 stands.

**Deferred with the explorer:** §17.7–§17.10.

**New:**

- **Offline request acceptance.** A new `/v1/messages` arriving during an outage
  returns `200`, receives valid ping events, is transmitted on reconnect, and
  completes normally.
- **Expired credential on a queued request.** A request whose token expired during
  a long outage yields an *in-stream* Anthropic-compatible error rather than an
  HTTP error, and Claude Code recovers using a refreshed token.
- **Local cancellation of a queued request.** The request never reaches the relay
  and produces zero upstream spend.
- **Credential never at rest.** After a complete run, the local journal, the cloud
  event log, and all process logs contain no credential material.

Ping tolerance is not an acceptance test; it is Phase 0, and its measured value
becomes the §4.3 default.

---

## 7. Open questions still open

Carried forward from §18, unaffected by the decisions above:

- Does Claude Code require endpoints beyond `/v1/messages`,
  `/v1/messages/count_tokens`, and optional `/v1/models` during normal
  interactive use? (Phase 0 may answer this incidentally.)
- Which Claude Code headers are required for feature compatibility versus only
  cost and session attribution?
- Should the local/cloud transport graduate from WebSocket to QUIC or WebTransport
  after v0?
- What is the correct behavior when the user interrupts during an outage?
- Should the relay support tamper-evident hash-chain logs for an audit mode?

Resolved by this document: relay tenancy (§1.2), credential handling and storage
(§3), one WebSocket versus a pool (§5.1), and whether event logs store full
request bodies by default (§5.2 — yes, with 1-hour retention).

Deferred with the explorer: whether the explorer UI is read-only or also offers
replay and cancel controls.

Narrowed rather than resolved: the default per-device concurrency limit. Under
single-tenant there is no account to protect, so the §16.1 target of 20
concurrent streams serves as the working figure; a hard cap can wait until
measurement shows one is needed.

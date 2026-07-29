# moshllm: Claude network-outage survival spec

Status: draft  
Scope: Claude Code / Anthropic Messages API compatibility  
Primary goal: keep Claude usable when the client machine temporarily loses internet, such as a train going through a tunnel.
Implementation preference: Rust.

## 1. Summary

`moshllm` is a two-part proxy for Claude:

```text
Claude Code
  -> localhost moshllm gateway
  -> resumable moshllm link
  -> cloud moshllm relay
  -> Anthropic API
```

The local gateway gives Claude Code a stable localhost HTTP/SSE endpoint. The cloud relay keeps the real Anthropic request alive and records streamed events. If the laptop loses connectivity, Claude Code remains connected to localhost while the cloud relay continues receiving the model stream. When connectivity returns, the local gateway reconnects to the cloud relay and replays any missed events.

The core design principle is the Mosh principle:

> Do not preserve the network connection. Preserve the application state.

## 2. Problem

Claude Code talks to Anthropic over normal HTTPS. Streaming model responses use long-lived HTTP/SSE connections. On unstable networks, a temporary internet outage can break the TCP connection even though the user still wants the same Claude session to continue.

Examples:

- train tunnel
- laptop switching Wi-Fi networks
- cellular handoff
- captive portal interruption
- brief VPN drop
- laptop sleep/wake

Without `moshllm`, an in-flight request may fail, partial output may be lost, and Claude Code may need to retry from a state it cannot fully reconstruct.

## 3. Goals

- Make Claude Code talk to a local Anthropic-compatible gateway.
- Support many simultaneous Claude Code processes, sessions, subagents, and streaming requests.
- Keep Claude Code's local connection alive during client-side internet outages.
- Keep the upstream Anthropic stream alive from a stable cloud relay.
- Use an encrypted, authenticated local/cloud wireline.
- Record upstream streaming events durably.
- Replay missed events after the local gateway reconnects.
- Avoid duplicate upstream Anthropic requests for the same Claude Code request.
- Preserve Claude Code compatibility by implementing the Anthropic Messages API shape it expects.
- Provide an optional explorer mode that records and displays message traffic in both directions.
- Start with Claude only.

## 4. Non-goals

- Do not support Codex in the first version.
- Do not implement raw UDP reliability in v0.
- Do not make Anthropic itself resumable if the cloud relay loses its connection to Anthropic.
- Do not make local filesystem tools run while the laptop is fully offline.
- Do not support claude.ai subscription/OAuth passthrough in v0.
- Do not add model routing, provider fallback, prompt caching, or cost controls unless needed for outage survival.
- Do not sign every protocol frame in v0 unless a concrete threat model requires it.
- Do not require one local/cloud connection per Claude session.

## 5. Claude integration

Claude Code supports routing requests through an LLM gateway by setting `ANTHROPIC_BASE_URL`.

For local use:

```bash
export ANTHROPIC_BASE_URL=http://127.0.0.1:7345
export ANTHROPIC_AUTH_TOKEN=moshllm-local-dev
claude
```

The local process listens on `127.0.0.1:7345` and exposes an Anthropic-compatible API.

Minimum local endpoints:

- `POST /v1/messages`
- `POST /v1/messages/count_tokens`
- `GET /v1/models` eventually, optional for v0
- `GET /healthz`

Important Claude Code headers to preserve:

- `anthropic-version`
- `anthropic-beta`
- `X-Claude-Code-Session-Id`
- `X-Claude-Code-Agent-Id`
- `X-Claude-Code-Parent-Agent-Id`

The local gateway should use a strict header allowlist. It should not blindly forward all local headers to the cloud relay or Anthropic.

## 6. Architecture

### 6.1 Local gateway

The local gateway is the process Claude Code talks to. It is responsible for:

- accepting Anthropic-compatible HTTP requests from Claude Code
- assigning stable `request_id`s
- multiplexing many simultaneous Claude Code sessions and requests
- journaling active requests locally
- connecting to the cloud relay
- streaming Anthropic-compatible SSE events back to Claude Code
- sending keepalive pings to Claude Code while the local/cloud link is down
- reconnecting to the cloud relay after outage
- resuming each active request from the last emitted server event
- optionally serving a local explorer UI/API for inspecting captured traffic

The local gateway should bind to localhost by default.

### 6.2 Cloud relay

The cloud relay is the stable internet host. It is responsible for:

- authenticating local gateways
- receiving request starts/resumes/cancels
- opening real Anthropic API requests
- streaming upstream SSE events from Anthropic
- assigning monotonic server sequence numbers
- durably recording request metadata and server events
- replaying missed events to reconnecting local gateways
- preventing duplicate upstream starts for the same `request_id`
- handling many concurrent upstream Anthropic requests per authenticated local gateway
- enforcing account/device concurrency limits without corrupting active streams

The cloud relay holds the real Anthropic API key in v0.

### 6.3 Anthropic upstream

The cloud relay talks to Anthropic using the normal Messages API. For streaming requests, it receives Anthropic SSE events and records them exactly enough to replay them to the local gateway.

### 6.4 Parallel sessions and multiplexing

`moshllm` should assume the user may run many Claude Code instances at the same time.

The local gateway should be a long-running daemon shared by all local Claude Code processes using the same `ANTHROPIC_BASE_URL`.

Concurrency model:

- A Claude Code process may create one or more HTTP/SSE requests.
- A Claude Code session is identified primarily by `X-Claude-Code-Session-Id` when present.
- Subagents are identified by `X-Claude-Code-Agent-Id` and `X-Claude-Code-Parent-Agent-Id` when present.
- Every Anthropic request handled by `moshllm` gets a unique `request_id`.
- `request_id` is the stream id for local/cloud multiplexing.
- A single authenticated local/cloud WebSocket should carry many active request streams.
- Different `request_id`s are independent. There is no cross-request ordering guarantee.
- Ordering is strict only within a single `request_id`.

The local gateway maintains a routing table:

```text
request_id -> local HTTP response writer
request_id -> Claude Code session id
request_id -> agent id / parent agent id
request_id -> last emitted server_seq
request_id -> local journal cursor
```

The cloud relay maintains a corresponding routing table:

```text
request_id -> upstream Anthropic request task
request_id -> durable event log
request_id -> authenticated client/device id
request_id -> terminal status
```

On reconnect, the local gateway resumes all still-active request streams. It may send one `resume_request` frame per request or a batched `resume_all` frame.

Backpressure rule:

> A slow or blocked local Claude Code stream must not block unrelated active streams.

Implementation guidance:

- Use per-request queues between the local/cloud reader and each local HTTP response writer.
- Keep reading from the local/cloud WebSocket even if one local Claude Code response is slow.
- Persist received events before attempting to emit them locally.
- If an in-memory per-request queue exceeds its limit, spill to the local SQLite journal and continue from the journal cursor.
- Apply configurable cloud-side concurrency limits per account/device.
- Return explicit overload errors when limits are exceeded; do not silently queue unbounded upstream requests.

## 7. Request lifecycle

### 7.1 Streaming request happy path

1. One Claude Code process sends `POST /v1/messages` to `localhost`.
2. The local gateway parses the request.
3. The local gateway creates:
   - `request_id`
   - `claude_code_session_id`
   - `agent_id`, if present
   - `parent_agent_id`, if present
   - `client_seq`
   - `body_hash`
4. The local gateway stores the request in its local journal.
5. The local gateway sends `start_request` to the cloud relay.
6. The cloud relay persists request metadata before opening Anthropic.
7. The cloud relay opens the real `POST /v1/messages` request to Anthropic.
8. Anthropic sends SSE events.
9. The cloud relay records each SSE event as:
   - `request_id`
   - `server_seq`
   - `event_name`
   - `event_data`
   - `received_at`
10. The cloud relay forwards each event to the local gateway.
11. The local gateway writes the event to its local journal.
12. The local gateway emits the event to Claude Code as normal Anthropic SSE.
13. The local gateway records `last_emitted_server_seq`.
14. When Anthropic completes, the cloud relay records `request_complete`.
15. The local gateway emits the final SSE event and closes the local response.

### 7.2 Client-side outage

1. Claude Code remains connected to localhost.
2. The local gateway detects that the cloud relay link is down.
3. The local gateway keeps the Claude Code SSE response alive with valid Anthropic `ping` events.
4. The cloud relay continues reading from Anthropic.
5. The cloud relay continues appending events to the durable event log.
6. When the network returns, the local gateway reconnects.
7. The local gateway sends:

   ```json
   {
     "type": "resume_request",
     "request_id": "req_123",
     "last_seen_server_seq": 418
   }
   ```

8. The cloud relay replays all events after `418`.
9. The local gateway emits replayed events to Claude Code in order.
10. Once caught up, forwarding continues live.

### 7.3 Local request retry

If the local gateway loses its cloud connection before receiving an acknowledgement, it retries `start_request` with the same `request_id` and `body_hash`.

The cloud relay must treat `start_request` as idempotent:

- same `request_id` + same `body_hash`: return existing request state
- same `request_id` + different `body_hash`: reject with conflict
- new `request_id`: create and persist before opening Anthropic

### 7.4 Cancellation

If Claude Code closes the local HTTP request, the local gateway sends `cancel_request`.

The cloud relay should:

- stop forwarding to Anthropic if possible
- mark the request canceled
- retain the event log for debugging/replay

If the local gateway is offline when Claude Code cancels, it records the cancellation locally and sends it after reconnect. The cloud relay may already have completed the upstream request by then.

## 8. Wireline and local/cloud protocol

v0 should use WebSocket over TLS between local gateway and cloud relay:

```text
local moshllm <-> wss://relay.example.com <-> cloud moshllm relay
```

QUIC/WebTransport may be considered later, but the first win is application-level resumability, not raw UDP.

### 8.1 Wireline recommendation

Use:

- WebSocket over TLS (`wss://`) as the persistent bidirectional local/cloud stream
- normal server TLS certificates for the cloud relay
- Rustls-compatible TLS tooling where possible
- application-level request IDs, sequence numbers, hashes, and replay semantics inside the encrypted stream

TLS provides confidentiality and integrity for connected streams. The mosh-like behavior comes from the protocol frames and durable logs, not from customizing TLS.

The local/cloud wireline is multiplexed. A single WebSocket connection can carry frames for many active `request_id`s. The receiver demultiplexes request-scoped frames by `request_id`.

### 8.2 Authentication recommendation

Preferred v0 authentication: TLS plus Ed25519 device identity.

Setup flow:

1. Local gateway generates an Ed25519 keypair on first setup.
2. Cloud relay stores the public key and maps it to an account/device.
3. On connect, the relay sends a nonce.
4. Local gateway signs:
   - nonce
   - timestamp
   - client id
   - protocol version
5. Relay verifies the signature.
6. Relay accepts the WebSocket session and associates it with that device.

This avoids long-lived bearer tokens in normal operation and avoids per-frame public-key signatures.

Alternative authentication: mutual TLS.

mTLS is also acceptable:

- local gateway stores a client certificate and private key
- relay requires client certificates
- relay maps certificate fingerprint to account/device
- local gateway may optionally pin the relay certificate or relay CA

mTLS is strong and infrastructure-native, but Ed25519 challenge auth is simpler to reason about in a product setup flow.

### 8.3 Frame signing

Do not sign every frame in v0.

Reasoning:

- TLS already protects confidentiality and integrity in transit.
- Every frame already has request/session IDs and sequence numbers.
- Request bodies are identified with `body_hash`.
- Replay is controlled by monotonic `client_seq` and `server_seq`.
- Per-frame signatures add implementation complexity before the relay trust model requires them.

Future versions may add per-frame signatures or hash-chain audit logs for tamper-evident archival mode.

### 8.4 Encoding

All local/cloud protocol frames are JSON in v0. A later binary encoding can be introduced after the frame semantics settle.

### 8.5 Common fields

Every frame includes:

```json
{
  "type": "frame_type",
  "protocol_version": 1,
  "frame_id": "frm_123",
  "sent_at": "2026-07-29T00:00:00Z"
}
```

Request-scoped frames also include `request_id`.

Sequence rules:

- `server_seq` is monotonic per `request_id`.
- `client_seq` is monotonic per `request_id` for client-originating request-scoped commands.
- There is no global ordering guarantee across different `request_id`s.
- Link-level frame ordering is not a correctness mechanism; it is only the transport order of the current WebSocket connection.

### 8.6 Frame types

#### `hello`

Sent by local gateway after connecting. In the Ed25519 auth flow, this frame identifies the client and requests a challenge.

```json
{
  "type": "hello",
  "protocol_version": 1,
  "client_id": "client_abc",
  "auth": {
    "type": "ed25519-challenge"
  }
}
```

#### `auth_challenge`

Sent by cloud relay in response to `hello`.

```json
{
  "type": "auth_challenge",
  "client_id": "client_abc",
  "nonce": "base64url-random-nonce",
  "server_time": "2026-07-29T00:00:00Z"
}
```

#### `auth_response`

Sent by local gateway after signing the challenge.

```json
{
  "type": "auth_response",
  "client_id": "client_abc",
  "timestamp": "2026-07-29T00:00:01Z",
  "signature_alg": "ed25519",
  "signature": "base64url-signature"
}
```

#### `hello_ack`

Sent by cloud relay after authenticating the local gateway.

```json
{
  "type": "hello_ack",
  "protocol_version": 1,
  "relay_id": "relay_us_central_1",
  "server_time": "2026-07-29T00:00:00Z"
}
```

#### `start_request`

Sent by local gateway for a new Anthropic request.

```json
{
  "type": "start_request",
  "request_id": "req_123",
  "claude_code_session_id": "claude_session_abc",
  "agent_id": "agent_abc",
  "parent_agent_id": "agent_parent_abc",
  "client_seq": 1,
  "method": "POST",
  "path": "/v1/messages",
  "headers": {
    "anthropic-version": "2023-06-01",
    "anthropic-beta": "..."
  },
  "body_hash": "sha256:...",
  "body": {
    "model": "claude-...",
    "stream": true,
    "messages": []
  }
}
```

#### `request_ack`

Sent by cloud relay once the request is durably accepted.

```json
{
  "type": "request_ack",
  "request_id": "req_123",
  "accepted": true,
  "first_server_seq": 1,
  "next_server_seq": 1
}
```

#### `server_event`

Sent by cloud relay for every Anthropic SSE event.

```json
{
  "type": "server_event",
  "request_id": "req_123",
  "server_seq": 419,
  "event_name": "content_block_delta",
  "event_data": {
    "type": "content_block_delta",
    "index": 0,
    "delta": {
      "type": "text_delta",
      "text": "hello"
    }
  }
}
```

The local gateway converts this to Anthropic SSE:

```text
event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hello"}}

```

#### `resume_request`

Sent by local gateway after reconnect for one active request.

```json
{
  "type": "resume_request",
  "request_id": "req_123",
  "last_seen_server_seq": 418
}
```

#### `resume_all`

Sent by local gateway after reconnect when many requests were active.

```json
{
  "type": "resume_all",
  "requests": [
    {
      "request_id": "req_123",
      "last_seen_server_seq": 418
    },
    {
      "request_id": "req_456",
      "last_seen_server_seq": 12
    }
  ]
}
```

The relay may replay events for these requests interleaved on the same WebSocket. Each individual request's events must remain in `server_seq` order.

#### `request_complete`

Sent by cloud relay when the upstream stream has completed.

```json
{
  "type": "request_complete",
  "request_id": "req_123",
  "final_server_seq": 502,
  "status": "completed",
  "upstream_message_id": "msg_..."
}
```

#### `request_error`

Sent by cloud relay when the request fails.

```json
{
  "type": "request_error",
  "request_id": "req_123",
  "server_seq": 503,
  "source": "anthropic",
  "retryable": false,
  "status_code": 529,
  "message": "Overloaded"
}
```

#### `cancel_request`

Sent by local gateway when Claude Code closes the local request.

```json
{
  "type": "cancel_request",
  "request_id": "req_123",
  "client_seq": 2,
  "reason": "client_disconnected"
}
```

#### `ping` / `pong`

Used on the local/cloud protocol to detect link health.

```json
{
  "type": "ping",
  "nonce": "..."
}
```

## 9. Persistence

### 9.1 Local journal

The local gateway persists:

- local `client_id`
- active request metadata
- request body hash
- Claude Code session and agent ids
- last sent client frame sequence
- last received server sequence
- last emitted server sequence
- queued cancellations
- captured traffic, if traffic capture is enabled
- explorer indexes, if explorer mode is enabled

SQLite is sufficient for v0.

### 9.2 Cloud event log

The cloud relay persists:

- user/account id
- local client id
- Claude Code session id
- Claude Code agent id and parent agent id
- request id
- request body hash
- sanitized request headers
- request body
- upstream Anthropic request metadata
- every upstream SSE event with `server_seq`
- terminal status
- timestamps

The event log is the source of truth for replay.

### 9.3 Retention

Default retention should be short because prompts and outputs may contain sensitive source code.

Suggested defaults:

- active requests: until complete plus 24 hours
- completed request event logs: 24 hours
- debug logs: redact request bodies by default
- configurable local and cloud retention

## 10. Explorer and traffic capture

The local process should optionally provide a Wireshark-like explorer for seeing what is being said in both directions.

Suggested command:

```bash
moshllm local --explorer
```

Suggested default explorer bind address:

```text
http://127.0.0.1:7346
```

The explorer should be served by the same local process as the local gateway, but on a separate localhost port.

### 10.1 Explorer views

The explorer should show:

- Claude Code -> local gateway HTTP requests
- Claude Code session/agent grouping
- local gateway -> cloud relay protocol frames
- cloud relay -> Anthropic upstream requests
- Anthropic -> cloud relay SSE events
- cloud relay -> local gateway live/replayed frames
- local gateway -> Claude Code SSE output
- reconnect and outage timeline
- sequence numbers, gaps, duplicates, and replay ranges
- per-request stream routing and queue depth
- request status: active, replaying, completed, canceled, failed
- timing: first byte, outage duration, replay duration, completion

### 10.2 Wireshark-like UI layout

The explorer should feel like a packet inspector for Claude traffic.

Primary layout:

```text
+-------------------------------------------------------------------+
| Session tabs: [session A] [session B] [subagent C] [...]           |
+-------------------------------------------------------------------+
| Filter/search bar                                                  |
+-------------------------------+-----------------------------------+
| Message/event list             | Decoded detail tree               |
| time | dir | layer | type | id |                                   |
| ...                           |                                   |
+-------------------------------+-----------------------------------+
| Raw payload / pretty JSON / SSE text / frame bytes                 |
+-------------------------------------------------------------------+
| Timeline: request start -> outage -> replay -> complete            |
+-------------------------------------------------------------------+
```

Session tabs:

- one tab per Claude Code session id when `X-Claude-Code-Session-Id` is present
- nested or grouped subagent views when agent headers are present
- fallback tab per local process/request group if Claude Code does not provide a session id
- an "All traffic" tab for global ordering across sessions
- badges for active requests, outage/replay state, errors, and queue depth

Message/event list:

- timestamp
- direction
- layer
- type
- request id
- Claude Code session id
- agent id
- sequence number
- size
- status
- replay/live indicator

Decoded detail tree:

- expandable protocol layers
- field names, values, and derived meaning
- warnings for missing sequence numbers, replay gaps, duplicate frames, unexpected ordering, or redacted fields
- links from a decoded event to related request/response/tool events

Raw payload pane:

- raw JSON
- pretty JSON
- raw SSE text
- copied cURL or replay/debug representation when safe
- explicit redaction markers where data is hidden

Timeline:

- local request accepted
- cloud request acknowledged
- Anthropic first byte
- local/cloud outage start/end
- replay start/end
- tool-use boundaries
- completion/cancel/error

### 10.3 Decoders

The explorer should decode traffic at multiple layers:

```text
Claude HTTP layer
  method, path, status, headers, request body, response stream

Anthropic Messages layer
  model, messages, system prompt, tools, tool results, stop reason, usage

Anthropic SSE layer
  message_start, content_block_start, content_block_delta,
  content_block_stop, message_delta, message_stop, ping, error

moshllm local/cloud layer
  hello, auth_challenge, auth_response, start_request, request_ack,
  server_event, resume_request, resume_all, request_complete,
  request_error, cancel_request, ping, pong

Continuity layer
  request_id, client_seq, server_seq, last_seen_server_seq,
  live/replayed, gap/duplicate detection, body_hash verification
```

Decoder behavior:

- Each captured event has a raw representation and one or more decoded representations.
- Decoders should be versioned so old captures remain inspectable after protocol changes.
- Decoder failures should not hide raw data.
- Unknown future Anthropic SSE event types should show as unknown-but-preserved events.
- Derived fields should be marked as derived rather than raw.

### 10.4 Filters and search

The explorer should support Wireshark-style filtering.

Useful filters:

```text
session == "..."
request == "req_123"
agent == "..."
direction == "cloud->local"
layer == "anthropic.sse"
type == "content_block_delta"
replayed == true
error == true
seq.gap == true
contains("tool_use")
```

The exact filter language can be simple in v0, but the data model should preserve enough indexed fields to make fast filtering possible.

### 10.5 Capture levels

Traffic capture should be explicit and configurable.

Recommended capture levels:

```text
metadata
  request ids, session ids, sequence numbers, status, timings, byte counts

headers
  metadata plus sanitized HTTP/protocol headers

full
  full request bodies, Anthropic SSE payloads, tool payloads, and protocol frames
```

Default capture level should be `metadata`.

Development mode may enable `full`, but the CLI should make the sensitivity obvious.

### 10.6 Redaction

The explorer and logs should support redaction:

- hide API keys and bearer tokens
- hide local/cloud auth material
- redact selected headers
- optionally redact request bodies
- optionally redact tool results

Normal process logs should never include full message bodies unless explicitly configured.

### 10.7 Local storage

Explorer data should be backed by the local SQLite journal.

The local gateway should record enough local/cloud metadata to debug reconnect behavior even when full payload capture is disabled.

For `full` capture, the local journal may store:

- local request body
- emitted local SSE events
- local/cloud protocol frames
- replayed event ranges
- local error/cancel events
- decoder outputs or cached decoder indexes, if needed for UI performance

Cloud-side full capture is separately controlled by cloud retention policy. Local explorer mode should clearly distinguish local-captured events from cloud-only events.

## 11. SSE behavior toward Claude Code

The local gateway must emit valid Anthropic-style SSE.

Rules:

- Preserve Anthropic event names.
- Preserve event ordering.
- Do not emit fake text deltas.
- During outage, emit only valid keepalive `ping` events.
- Do not invent custom SSE events unless Claude Code tolerance has been tested.
- If a request fails, translate the failure into the closest Anthropic-compatible stream error.

During a local/cloud outage, the local gateway can emit:

```text
event: ping
data: {"type":"ping"}

```

This keeps the local Claude Code stream active without pretending the model produced content.

## 12. Tool-call behavior

Claude Code may receive tool-use instructions from Claude, execute local tools, then send tool results in a later `/v1/messages` request.

During network outage:

- If Claude has already produced tool-use SSE events, the cloud relay records them.
- The local gateway delivers those tool-use events after reconnect.
- Claude Code executes the local tool after receiving the replayed tool-use event.
- The next request containing tool results is queued by the local gateway if the cloud link is still down.

Limit:

> `moshllm` cannot make local tools run while the laptop is offline and the tool request has not yet reached Claude Code.

Future versions may support cloud-side workspaces or mirrored repos, but v0 does not.

## 13. Failure modes

### 13.1 Local/cloud outage

Expected and supported.

Behavior:

- local Claude Code stream stays open
- cloud relay continues upstream Anthropic stream
- local gateway sends ping events
- local gateway reconnects and resumes from last emitted sequence

### 13.2 Cloud/Anthropic outage

Not solved by `moshllm`.

Behavior:

- cloud relay records upstream failure
- local gateway replays any events already received
- request ends with an Anthropic-compatible error

### 13.3 Cloud relay crash

Partially supported only if request metadata and events were durably written.

If the process holding the upstream Anthropic TCP/SSE connection dies, v0 cannot resume that exact Anthropic stream. A production deployment should keep the relay supervised and avoid restarts during active requests.

### 13.4 Local gateway crash

Claude Code's localhost connection will break if the local gateway process crashes.

The local journal can let a restarted local gateway inspect active remote requests, but Claude Code may need to retry or resume at the application level.

### 13.5 Ambiguous upstream start

The cloud relay must persist request metadata before opening Anthropic. This avoids duplicate upstream starts after local retry.

If the relay crashes after opening Anthropic but before recording any event, v0 may not be able to prove whether the upstream request is still active. This should be treated as an implementation risk to minimize with careful ordering and durable state.

## 14. Security

### 14.1 Local binding

The local gateway binds to `127.0.0.1` by default.

If non-local binding is enabled, require explicit configuration and local auth.

### 14.2 Local/cloud authentication

The local gateway authenticates to the cloud relay using one of:

- Ed25519 challenge/response device identity
- mTLS
- bearer token, only for development or bootstrap

Preferred v0: Ed25519 challenge/response over TLS.

Bearer tokens are acceptable for development but should not be the primary production mechanism.

### 14.3 Upstream Anthropic credentials

In v0, the cloud relay stores the Anthropic API key. The local gateway should not require the user's Anthropic key.

Benefits:

- provider key stays off the laptop
- cloud relay can enforce usage limits
- cloud relay can dedupe requests before spending money

Tradeoff:

- cloud relay becomes trusted infrastructure with access to prompts and outputs

### 14.4 Data handling

The cloud relay sees and stores request/response contents for replay. This is unavoidable for outage survival.

Requirements:

- encrypt data at rest
- encrypt local/cloud traffic with TLS
- redact request bodies from normal logs
- separate event-log storage from operational logs
- configurable retention
- delete completed event logs after retention expires
- explicit full-capture opt-in for local explorer and cloud replay logs

### 14.5 Header handling

Use an allowlist.

Forward to Anthropic:

- `anthropic-version`
- `anthropic-beta`
- selected Claude Code attribution/session headers if needed
- request content headers needed for correctness

Do not forward:

- local gateway bearer token
- unrelated browser/client headers
- hop-by-hop headers
- local debug headers

### 14.6 Device key handling

The local gateway stores its Ed25519 private key in an OS-appropriate private config location.

Requirements:

- create the key with restrictive file permissions
- never print the private key
- never send the private key to the relay
- support key rotation
- support device revocation on the relay
- show the device id/fingerprint in diagnostics

## 15. Implementation stack

The preferred implementation language is Rust.

Suggested crates and components:

- `tokio` for async runtime
- `axum` for the local HTTP gateway, cloud relay API, and explorer HTTP server
- Axum WebSocket support or `tokio-tungstenite` for local/cloud WebSocket transport
- `reqwest` for Anthropic upstream HTTP/SSE
- `serde` / `serde_json` for protocol frame encoding
- `sqlx` with SQLite for local journal
- Postgres for production cloud relay persistence; SQLite is acceptable for early single-node prototypes
- `ed25519-dalek` for device challenge signatures
- `rustls` stack for TLS where application-managed TLS is needed
- `tracing` for structured operational logs

Implementation preference:

- keep protocol frame types in a shared Rust crate
- keep local gateway, cloud relay, and explorer as separate modules
- allow one binary with subcommands:

  ```bash
  moshllm local
  moshllm relay
  moshllm explorer
  ```

The explorer may run inside `moshllm local --explorer` or as a separate subcommand that reads the same local SQLite journal.

## 16. MVP

### 16.1 MVP requirements

- Local gateway accepts `POST /v1/messages` with `stream: true`.
- Local gateway forwards request to cloud relay.
- Cloud relay forwards request to Anthropic.
- Local/cloud wireline uses WebSocket over TLS.
- One local/cloud WebSocket can multiplex many active request streams.
- Local/cloud authentication uses Ed25519 challenge/response or a development bearer token.
- Cloud relay records upstream SSE events with monotonic `server_seq`.
- Local gateway emits Anthropic-compatible SSE to Claude Code.
- Local gateway detects local/cloud disconnect.
- Local gateway keeps Claude Code stream alive with `ping` events.
- Local gateway reconnects and sends `resume_request`.
- Cloud relay replays missed events by sequence number.
- Duplicate `start_request` with same `request_id` does not create a duplicate Anthropic request.
- Local gateway can capture at least `metadata` traffic into SQLite.
- Explorer can show active/completed requests and sequence/replay timelines.
- Explorer presents Claude sessions as tabs.
- Explorer provides a message/event list, decoded detail tree, raw payload pane, and basic filters.
- Explorer includes decoders for local/cloud frames and Anthropic SSE events.
- v0 is tested with at least 20 concurrent streaming requests from one local gateway.

### 16.2 MVP exclusions

- Non-streaming requests may be simple pass-through.
- `/v1/models` can return a minimal static response or 404 until needed.
- `/v1/messages/count_tokens` can be pass-through without resumability.
- Cloud relay crash recovery can be limited.
- Raw UDP/QUIC can wait.
- Subscription/OAuth passthrough can wait.
- Per-frame signatures can wait.
- Full payload explorer mode can be development-only initially.
- Horizontal cloud relay scaling can wait, as long as a single relay process supports many concurrent requests.
- Advanced filter language, saved views, and export formats can wait.

## 17. Acceptance tests

### 17.1 Basic passthrough

Given Claude Code is configured with:

```bash
export ANTHROPIC_BASE_URL=http://127.0.0.1:7345
```

When Claude Code sends a normal streaming request, it receives a valid streaming Claude response through `moshllm`.

### 17.2 Train tunnel simulation

Given a long-running streaming Claude request is active,
when the local machine loses internet for 60 seconds,
then Claude Code does not receive a connection error,
and the local stream receives valid ping events,
and after reconnect the missing Claude events are replayed in order,
and the final response completes successfully.

### 17.3 No duplicate upstream spend

Given the local gateway retries `start_request` after a disconnect,
when the cloud relay has already accepted the request,
then the cloud relay resumes the existing request instead of opening a second Anthropic request.

### 17.4 Ordered replay

Given the local gateway last emitted `server_seq = 100`,
when it reconnects,
then the cloud relay sends events starting at `101`,
and the local gateway emits them to Claude Code in sequence with no gaps or duplicates.

### 17.5 Tool-use pause

Given Anthropic emits a tool-use event while the laptop is offline,
when the laptop reconnects,
then Claude Code receives the tool-use event,
executes the local tool,
and sends the next `/v1/messages` request through the local gateway.

### 17.6 Auth handshake

Given a registered local device key,
when the local gateway connects to the relay,
then the relay sends a challenge,
and the local gateway signs it,
and the relay accepts the session only if the signature verifies.

### 17.7 Explorer metadata mode

Given explorer mode is enabled with `metadata` capture,
when a streaming request runs through `moshllm`,
then the explorer shows request ids, sequence numbers, status, timings, and replay ranges,
and it does not store full prompts or output text.

### 17.8 Explorer full mode

Given explorer mode is enabled with `full` capture,
when a streaming request runs through `moshllm`,
then the explorer can show Claude Code request bodies, local/cloud frames, Anthropic SSE events, and local SSE output,
with secrets redacted.

### 17.9 Explorer packet inspection

Given multiple Claude Code sessions are active,
when the user opens the explorer,
then each session appears as a tab,
and selecting a tab shows a message/event list for that session,
and selecting one event shows decoded fields and raw payload,
and the "All traffic" tab can show events across sessions.

### 17.10 Explorer continuity decode

Given a stream experiences an outage and replay,
when the user inspects the affected request in the explorer,
then the explorer shows live versus replayed events,
last seen sequence numbers,
any sequence gaps or duplicates,
and the outage/replay interval on the timeline.

### 17.11 Parallel stream outage

Given 20 concurrent streaming Claude requests are active from one local gateway,
when the local machine loses internet for 60 seconds,
then none of the local Claude Code streams fail solely because of the local/cloud outage,
and after reconnect each request resumes from its own last emitted `server_seq`,
and replay for one request does not corrupt or reorder another request.

### 17.12 Slow consumer isolation

Given multiple streaming Claude requests are active,
when one local Claude Code response reader becomes slow or blocked,
then unrelated request streams continue to receive events,
and the blocked stream's received events are preserved in the local journal or bounded per-request queue.

## 18. Open questions

- How long will Claude Code tolerate a local SSE stream that emits only Anthropic `ping` events?
- Does Claude Code require any additional endpoints beyond `/v1/messages`, `/v1/messages/count_tokens`, and optional `/v1/models` during normal interactive use?
- Which Claude Code headers are required for full feature compatibility versus only cost/session attribution?
- Should local/cloud graduate from WebSocket to QUIC or WebTransport after v0?
- Should event logs store full request bodies by default, or should users explicitly opt into replay durability for sensitive projects?
- Can the relay safely support user-provided Anthropic API keys without storing them long term?
- What is the right behavior when the user interrupts during a local/cloud outage?
- Should the local explorer UI be read-only by default, or should it also offer request replay/cancel controls?
- Should the cloud relay support tamper-evident hash-chain logs for audit/debug mode?
- What should the default per-device concurrency limit be?
- Should the local gateway use one WebSocket for all active requests or a small pool of WebSockets under heavy load?

## 19. References

- Mosh: https://mosh.org/
- Mosh paper: https://www.usenix.org/conference/atc12/technical-sessions/presentation/winstein
- Claude Code LLM gateway docs: https://code.claude.com/docs/en/llm-gateway
- Claude Code environment variables: https://code.claude.com/docs/en/env-vars
- Anthropic streaming Messages API: https://platform.claude.com/docs/en/build-with-claude/streaming

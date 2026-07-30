# moshllm

Keep Claude Code working when your laptop loses internet.

Claude Code talks to a proxy on `localhost`. That proxy keeps your connection
alive while a small relay you run in the cloud holds the real Anthropic request
open and records everything the model sends. When your network comes back, the
missed output is replayed in order and the response finishes as if nothing
happened.

Named for [mosh](https://mosh.org/), and built on its principle: don't preserve
the connection, preserve the application state.

```
Claude Code  ──▶  moshllm local  ══▶  moshllm relay  ──▶  Anthropic
  (laptop)         (localhost)        (your VPS)
                        │
                   tunnel drops here — the relay keeps reading,
                   the local stream stays alive on pings,
                   and resumes from its last sequence number
```

## Why not just `mosh` into a cloud box?

You should, if that works for you. Run Claude Code on a VPS over `mosh` and
tunnels stop mattering — no code required.

moshllm exists for the case where that isn't good enough: **Claude Code stays on
your machine, so its tools act on your local filesystem.** You keep local file
edits, local test runs, and your actual working tree, and only the model
connection is made resumable. If you don't need local tools, use `mosh`.

## Status

**Not usable yet.** Under active development. The protocol, storage, device
authentication, and relay handshake are built and tested; the request path is
in progress.

What has been verified against a real Claude Code, rather than assumed:

- A stream carrying only keepalive `ping` events survives about **5 minutes**
  before Claude Code gives up. A train tunnel is comfortably inside that.
- Output withheld during an outage and replayed afterward is accepted in order,
  mid-message, with no duplication.
- A stalled token-count call doesn't kill the session — Claude Code retries on
  its own.

Measurements and method: [`spike/measure/results.md`](spike/measure/results.md).

## How it will work

```bash
# On your VPS
export MOSHLLM_AUTHORIZED_KEYS='<your laptop's public key>'
moshllm relay

# On your laptop
moshllm local --show-device-id   # prints the key to authorize above
moshllm local

# Point Claude Code at it
export ANTHROPIC_BASE_URL=http://127.0.0.1:7345
claude
```

The relay belongs behind a TLS-terminating reverse proxy.

## What it does with your credentials

The relay stores **no** Anthropic credential. Your credential travels with each
request inside the encrypted tunnel, is attached to the outbound call, and is
discarded — never written to disk, never logged, never included in any hash. A
test greps the raw database files for token material to keep it that way.

What you should know anyway: TLS terminates at the relay, so your token exists
in memory on a machine that isn't your laptop. And Anthropic sees the relay's IP
rather than yours. Both are inherent to proxying your own traffic; neither is
hidden from you.

The relay also necessarily sees your prompts and responses, because replaying
them is the entire feature. Event logs are purged an hour after a request
finishes, configurable.

## Known limits

- Outages longer than about 5 minutes end the local request. The relay still has
  the full response, but Claude Code has already hung up.
- A relay restart loses in-flight requests.
- Tools can't run offline if the model hasn't asked for them yet — moshllm makes
  the network resumable, not the model local.

## Documentation

- [`moshllm.md`](moshllm.md) — the specification
- [`CLAUDE.md`](CLAUDE.md) — orientation for working in this repo
- [`docs/superpowers/specs/`](docs/superpowers/specs/) — design decisions and why
- [`docs/superpowers/plans/`](docs/superpowers/plans/) — the implementation plan

## License

Not yet chosen.

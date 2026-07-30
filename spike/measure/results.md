# Phase 0 measurements

Raw results from `spike/measure/outage.sh`. Transfer the conclusions into
`docs/superpowers/plans/2026-07-29-moshllm-v0-outage-core.md` Tasks 2 and 3
once the runs are done.

## Ping tolerance (plan Task 2)

> **The two rows below are INVALID.** The spike closed the client response as
> soon as Anthropic finished generating, without checking whether the outage was
> still running (`spike/src/main.rs` upstream-ended branch, fixed in b96d258).
> `Flushed 0` on both rows is the tell: the outage-end flush never fired, so
> neither response survived to the end of its window. The 120s row emitted only
> 4 pings, i.e. roughly 60s of real silence.
>
> What they do establish: Claude Code tolerated ~45-60s of ping-only silence and
> then accepted the flushed backlog and completed. The mechanism works; the
> ceiling is still unmeasured. Re-run both after the fix.

| Requested | Silence held | Outcome | Pings | Flushed | Client error | When |
|---|---|---|---|---|---|---|
| 60s | ~45s | INVALID(completed) | 3 | 0 | — | 2026-07-29T17:10:45 |
| 120s | ~60s | INVALID(completed) | 4 | 0 | — | 2026-07-29T17:14:04 |
| 600s | **~295s** | **errored** | 20 | 0 | API Error: Response stalled mid-stream. The response above may be incomplete. | 2026-07-29T22:29:55 |

> **The 600s row is the ceiling measurement, and it is VALID.** Reconstructed from
> `logs/current.log` after `outage.sh` was interrupted before it could prompt;
> the log is stronger evidence than the prompt would have been.
>
> Injected 22:25:00.47. Twenty consecutive pings, 22:25:10 through 22:29:55, with
> zero content in between — including `upstream completed during outage; holding
> 130 chunks` at 22:25:59, confirming the b96d258 fix held the backlog rather than
> short-circuiting. Pings then stop and never resume, meaning `tx.send` failed:
> Claude Code closed the connection at ~+295s.
>
> `Flushed 0` here is expected, not a defect — the client died before the window
> closed, so there was nobody left to flush to. The original validity gate would
> have wrongly marked this INVALID; fixed so the gate depends on the outcome.
>
> **Ping-only tolerance: ~295-310s (~5 minutes).** Pings do sustain the stream;
> the ceiling is minutes, not seconds. §17.2's 60s train-tunnel case passes with
> roughly 5x margin.


## count_tokens under stall (plan Task 3)

| Stall | Behavior | Session survived | Reacted after | When |
|---|---|---|---|---|
| 60s | proceeded | yes | — | 2026-07-29T17:52:27 |
| 61s | retried | yes | — | 2026-07-29T17:54:33 |
| Turn already in flight, then stall | paused, then recovered | **yes** | No user-visible error at all |
| Stall open first, then prompt | API error -> `502 status code (no body) - Retrying in 0s - attempt 3/10` -> recovered | **yes** | Claude Code retried on its own, up to 10 attempts |

> **Plan §4.2 holds: queueing `count_tokens` is safe.** A stalled or failed token
> count does not kill the session under either ordering. The local-estimate
> alternative is not needed.
>
> **The load-bearing discovery is the retry loop.** Claude Code retries failed
> calls itself, ~10 attempts, and recovers. That directly supports two other
> design decisions: surfacing a 401 as an in-stream `authentication_error` so the
> client refreshes and retries (§3.2), and translating post-header failures into
> in-stream errors rather than HTTP statuses (§4.3). The client is a cooperative
> retrier, not a fragile one.
>
> **New finding — the empty-bodied 502 is a defect to avoid.** That 502 came from
> the spike's own error path (`StatusCode::BAD_GATEWAY` + `Body::empty()`).
> Survivable, but it cost the client two wasted attempts before it recovered
> because there was no error body to classify. Plan Task 13's `count_tokens`
> handler is worse: on a missing upstream response it returns **200 with `{}`**,
> which Claude Code could read as a legitimate token count of zero. Amended --
> see Task 13.

## Caveat on the subscription-auth finding (added 2026-07-29, post-hoc)

**This finding is probable, not verified.** The spike forwarded both
`authorization` and `x-api-key` upstream and logged neither, so nothing in the
measurement distinguishes which credential Claude Code actually sent. If
`ANTHROPIC_API_KEY` had been set in the measuring shell, Claude Code would have
sent `x-api-key` and the runs would have validated the **API-key** path while
being recorded as validating the **subscription OAuth** path — a materially
different conclusion, since design §3's whole OAuth-passthrough decision rests
on the latter.

Evidence it is nonetheless probable: `ANTHROPIC_API_KEY`, `ANTHROPIC_AUTH_TOKEN`,
`ANTHROPIC_BASE_URL`, and `ANTHROPIC_PROFILE` are all unset in a shell
initialized from the same user profile.

**How it gets settled without restoring the deleted spike:** the real gateway's
`filter_forwardable` already extracts the credential and `Credential`'s `Debug`
prints the *scheme* only (`Bearer` vs `x-api-key`) with the token redacted. The
first genuine end-to-end run through `moshllm local` will therefore show which
path is in use, safely and with no new code. Confirm it then.


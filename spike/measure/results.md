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


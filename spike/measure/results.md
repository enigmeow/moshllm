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

| Outage | Outcome | Pings | Flushed | Client error | When |
|---|---|---|---|---|---|
| 60s | INVALID(completed) | 3 | 0 | — | 2026-07-29T17:10:45 |
| 120s | INVALID(completed) | 4 | 0 | — | 2026-07-29T17:14:04 |

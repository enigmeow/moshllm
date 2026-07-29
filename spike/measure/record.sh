#!/usr/bin/env bash
# Append one measurement row to spike/measure/results.md.
# Called by outage.sh; safe to call directly.
#
# Usage: ./spike/measure/record.sh <secs> <outcome> <pings> <flushed> [error text]
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
OUT="$REPO/spike/measure/results.md"

SECS="${1:?missing seconds}"
OUTCOME="${2:?missing outcome}"
PINGS="${3:-?}"
FLUSHED="${4:-?}"
ERRTEXT="${5:-}"
# Silence actually sustained, derived from the ping count. For an aborted run
# this is the real result; the requested window is only an upper bound.
HELD="${6:-}"
[ -z "$HELD" ] && HELD="?" || HELD="${HELD}s"

# Keep the table cell intact if the error text contains a pipe.
ERRTEXT="${ERRTEXT//|/\\|}"
[ -z "$ERRTEXT" ] && ERRTEXT="—"

if [ ! -f "$OUT" ]; then
  cat > "$OUT" <<'HEADER'
# Phase 0 measurements

Raw results from `spike/measure/outage.sh`. Transfer the conclusions into
`docs/superpowers/plans/2026-07-29-moshllm-v0-outage-core.md` Tasks 2 and 3
once the runs are done.

## Ping tolerance (plan Task 2)

| Requested | Silence held | Outcome | Pings | Flushed | Client error | When |
|---|---|---|---|---|---|---|
HEADER
fi

printf '| %ss | %s | %s | %s | %s | %s | %s |\n' \
  "$SECS" "$HELD" "$OUTCOME" "$PINGS" "$FLUSHED" "$ERRTEXT" \
  "$(date +%Y-%m-%dT%H:%M:%S)" \
  >> "$OUT"

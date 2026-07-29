#!/usr/bin/env bash
# Measure how Claude Code behaves when count_tokens stalls (plan Task 3, Step 4).
#
# Usage:  ./spike/measure/count-tokens.sh 60
#
# Unlike /v1/messages, count_tokens is non-streaming: there is no ping to send,
# so the spike simply holds the HTTP response open. What we are measuring is
# Claude Code's client-side timeout on that call, and whether a failure there
# kills the session.
set -euo pipefail

SECS="${1:-60}"
if ! [[ "$SECS" =~ ^[0-9]+$ ]] || [ "$SECS" -lt 1 ]; then
  echo "Usage: $0 <seconds>   (positive integer)" >&2
  exit 1
fi

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
LOG="$REPO/spike/measure/logs/current.log"
OUT="$REPO/spike/measure/results.md"

if ! lsof -nP -iTCP:7345 -sTCP:LISTEN >/dev/null 2>&1; then
  echo "ERROR: nothing listening on 127.0.0.1:7345 — start preflight.sh first." >&2
  exit 1
fi

cat <<'SETUP'
This one needs a turn that makes Claude Code count tokens — a long context does
it. Paste a large file into the session, or use a session that already has a
lot of history, then send a short follow-up prompt.

The stall applies to any count_tokens call that arrives during the window.

SETUP

read -r -p "Press Enter to open a ${SECS}s stall window (Ctrl-C to abort): " _

echo "[$(date +%H:%M:%S)] stalling count_tokens for ${SECS}s"
curl -sf -X POST "http://127.0.0.1:7345/spike/outage?secs=${SECS}" >/dev/null

echo "Now send a prompt in the Claude Code terminal. Watch what it does."
END=$(( $(date +%s) + SECS ))
while [ "$(date +%s)" -lt "$END" ]; do
  printf '\r  %3ds remaining ' "$(( END - $(date +%s) ))"
  sleep 2
done
printf '\r%*s\r' 40 ''

echo "[$(date +%H:%M:%S)] stall window elapsed"
echo

cat <<'ASK'
What did Claude Code do?

  proceeded  - carried on without the count, no user-visible problem
  retried    - visibly retried and then succeeded
  errored    - surfaced an error but the session stayed usable
  aborted    - the session died

The distinction that matters: "aborted" means a cheap bookkeeping call can kill
a session during an outage, which overturns the plan's decision to queue
count_tokens and sends us to the local-estimate alternative instead.

ASK

read -r -p "Behavior [proceeded/retried/errored/aborted]: " BEHAVIOR
read -r -p "Session survived? [yes/no]: " SURVIVED
read -r -p "Roughly how long before it reacted, in seconds (blank if unknown): " REACTED

if ! grep -q '^## count_tokens' "$OUT" 2>/dev/null; then
  cat >> "$OUT" <<'HEADER'

## count_tokens under stall (plan Task 3)

| Stall | Behavior | Session survived | Reacted after | When |
|---|---|---|---|---|
HEADER
fi

printf '| %ss | %s | %s | %s | %s |\n' \
  "$SECS" "$BEHAVIOR" "$SURVIVED" "${REACTED:-—}" "$(date +%Y-%m-%dT%H:%M:%S)" \
  >> "$OUT"

echo
echo "Recorded to spike/measure/results.md"
if [ "$SURVIVED" = "no" ]; then
  echo
  echo "  ^ This is the outcome that changes the design. Flag it when you"
  echo "    report back — plan §4.2 needs revisiting before Task 4."
fi

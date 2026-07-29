#!/usr/bin/env bash
# Inject an outage of N seconds and report what the spike did.
#
# Usage:  ./spike/measure/outage.sh 60
#
# Run this while Claude Code is actively streaming a long response through the
# spike. preflight.sh must already be running.
set -euo pipefail

SECS="${1:-60}"
if ! [[ "$SECS" =~ ^[0-9]+$ ]] || [ "$SECS" -lt 1 ]; then
  echo "Usage: $0 <seconds>   (positive integer)" >&2
  exit 1
fi

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
LOGDIR="$REPO/spike/measure/logs"
LOG="$LOGDIR/current.log"

if [ ! -e "$LOG" ]; then
  echo "ERROR: no live spike log at $LOG — is preflight.sh running?" >&2
  exit 1
fi
if ! lsof -nP -iTCP:7345 -sTCP:LISTEN >/dev/null 2>&1; then
  echo "ERROR: nothing is listening on 127.0.0.1:7345 — start preflight.sh first." >&2
  exit 1
fi

# Byte offset before we start, so we only count events from THIS outage.
START_BYTES=$(wc -c < "$LOG" | tr -d ' ')

echo "Confirm Claude Code is streaming a response right now."
read -r -p "Press Enter to inject a ${SECS}s outage (Ctrl-C to abort): " _

T0=$(date +%s)
echo "[$(date +%H:%M:%S)] injecting ${SECS}s outage"
if ! curl -sf -X POST "http://127.0.0.1:7345/spike/outage?secs=${SECS}" >/dev/null; then
  echo "ERROR: the spike rejected the outage request." >&2
  exit 1
fi

# Progress while we wait, so a 600s run does not look hung.
END=$((T0 + SECS))
while [ "$(date +%s)" -lt "$END" ]; do
  REMAIN=$(( END - $(date +%s) ))
  PINGS=$(tail -c +"$((START_BYTES + 1))" "$LOG" | grep -c 'emitted keepalive ping' || true)
  printf '\r  %3ds remaining | pings emitted: %-3s ' "$REMAIN" "$PINGS"
  sleep 2
done
printf '\r%*s\r' 60 ''

echo "[$(date +%H:%M:%S)] outage window elapsed; waiting 20s for the flush"
sleep 20

TAIL=$(tail -c +"$((START_BYTES + 1))" "$LOG")
PINGS=$(printf '%s' "$TAIL" | grep -c 'emitted keepalive ping' || true)
FLUSHED=$(printf '%s' "$TAIL" | grep -c 'outage ended; flushed held chunks' || true)
STREAM_ERR=$(printf '%s' "$TAIL" | grep -ci 'stream error\|upstream error' || true)
HELD_THROUGH=$(printf '%s' "$TAIL" | grep -c 'upstream completed during outage' || true)

EXPECTED_PINGS=$(( SECS / 15 ))

echo
echo "──────── spike-side results for a ${SECS}s outage ────────"
printf '  keepalive pings emitted : %s (expected roughly %s at 15s cadence)\n' "$PINGS" "$EXPECTED_PINGS"
printf '  held chunks flushed     : %s\n' "$FLUSHED"
printf '  upstream finished early : %s\n' "$HELD_THROUGH"
printf '  upstream/stream errors  : %s\n' "$STREAM_ERR"
echo

# Validity gate. A run is only a measurement of THIS window if the client was
# actually starved for the whole window. Two independent signals confirm it:
# the outage-end flush fired, and the ping count is consistent with the window.
VALID=yes
if [ "$PINGS" -eq 0 ]; then
  VALID=no
  echo "  INVALID: zero pings. Either no request was in flight when you"
  echo "  injected, or the window was shorter than one 15s tick."
elif [ "$FLUSHED" -eq 0 ]; then
  VALID=no
  echo "  INVALID: the outage-end flush never fired, so the response did not"
  echo "  survive to the end of the window. Whatever the client did, it was"
  echo "  not a reaction to ${SECS}s of silence."
elif [ "$PINGS" -lt $(( EXPECTED_PINGS - 1 )) ]; then
  VALID=no
  printf '  INVALID: %s pings is well short of the ~%s a %ss window should\n' \
    "$PINGS" "$EXPECTED_PINGS" "$SECS"
  echo "  produce. The client was starved for less time than you asked for."
fi

if [ "$VALID" = "yes" ]; then
  echo "  VALID: client was starved for the full window."
else
  echo
  echo "  Do not treat this row as a measurement of ${SECS}s. Re-run it."
fi

if [ "$HELD_THROUGH" -gt 0 ]; then
  echo
  echo "  NOTE: Anthropic finished generating before the window ended. The"
  echo "  spike held the backlog and kept pinging, which is correct — this is"
  echo "  still a valid ${SECS}s silence test."
fi
if [ "$STREAM_ERR" -gt 0 ]; then
  echo
  echo "  NOTE: the spike logged an upstream error. Anthropic may have closed"
  echo "  the connection from its side — a different failure from Claude Code"
  echo "  timing out, and worth distinguishing in your notes."
fi

cat <<'ASK'
──────── now record the CLIENT side ────────
Only you can see this. In the Claude Code terminal:

  completed  - output resumed and the response finished normally
  errored    - Claude Code surfaced a connection/stream error
  hung       - no error, but the response never finished

ASK

read -r -p "Outcome [completed/errored/hung]: " OUTCOME
read -r -p "Client-visible error text, if any (blank if none): " ERRTEXT

if [ "$VALID" = "no" ]; then
  OUTCOME="INVALID($OUTCOME)"
fi

"$REPO/spike/measure/record.sh" \
  "$SECS" "$OUTCOME" "$PINGS" "$FLUSHED" "$ERRTEXT"

echo
echo "Recorded. Results file: spike/measure/results.md"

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
# Pings are the clock we actually have: one per 15s of enforced silence. For a
# run the client aborted, this is the measurement — how long it held, not how
# long you asked for.
HELD_SECS=$(( PINGS * 15 ))

echo
echo "──────── spike-side results for a ${SECS}s outage ────────"
printf '  keepalive pings emitted : %s (a full window would give ~%s)\n' "$PINGS" "$EXPECTED_PINGS"
printf '  silence sustained       : ~%ss\n' "$HELD_SECS"
printf '  held chunks flushed     : %s\n' "$FLUSHED"
printf '  upstream finished early : %s\n' "$HELD_THROUGH"
printf '  upstream/stream errors  : %s\n' "$STREAM_ERR"
echo

if [ "$HELD_THROUGH" -gt 0 ]; then
  echo "  NOTE: Anthropic finished generating before the window ended. The"
  echo "  spike held the backlog and kept pinging, which is correct — the"
  echo "  silence was still real."
fi
if [ "$STREAM_ERR" -gt 0 ]; then
  echo "  NOTE: the spike logged an upstream error. Anthropic may have closed"
  echo "  the connection from its side — a different failure from the client"
  echo "  giving up, and worth distinguishing in your notes."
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

# Validity depends on the outcome, because the two outcomes are measuring
# different things.
#
#   completed -> the claim is "the client survived the WHOLE window", so the
#                outage-end flush must have fired. No flush means the response
#                ended early and the window was never really tested.
#   errored   -> the claim is "the client gave up after ~HELD_SECS". A missing
#                flush is EXPECTED here: the client died before the window
#                closed, so there was nobody left to flush to. This is the most
#                informative kind of run, not an invalid one.
VALID=yes
REASON=""
if [ "$PINGS" -eq 0 ]; then
  VALID=no
  REASON="zero pings — either nothing was in flight when you injected, or the window was under one 15s tick"
else
  case "$OUTCOME" in
    completed)
      if [ "$FLUSHED" -eq 0 ]; then
        VALID=no
        REASON="completed without the outage-end flush firing — the response ended before the window closed, so ${SECS}s was never tested"
      elif [ "$PINGS" -lt $(( EXPECTED_PINGS - 1 )) ]; then
        VALID=no
        REASON="only $PINGS of ~$EXPECTED_PINGS expected pings — the client was starved for less time than you asked for"
      fi
      ;;
    errored|hung)
      : # A missing flush is the expected signature. Nothing to invalidate.
      ;;
  esac
fi

echo
if [ "$VALID" = "yes" ]; then
  case "$OUTCOME" in
    completed)
      echo "  VALID: client survived the full ${SECS}s window."
      ;;
    *)
      printf '  VALID: client gave up after ~%ss of ping-only silence.\n' "$HELD_SECS"
      echo "  That number is the measurement — record it as the tolerance ceiling,"
      echo "  not the ${SECS}s you requested."
      ;;
  esac
else
  echo "  INVALID: $REASON"
  echo "  Do not treat this row as a measurement of ${SECS}s. Re-run it."
  OUTCOME="INVALID($OUTCOME)"
fi

"$REPO/spike/measure/record.sh" \
  "$SECS" "$OUTCOME" "$PINGS" "$FLUSHED" "$ERRTEXT" "$HELD_SECS"

echo
echo "Recorded. Results file: spike/measure/results.md"

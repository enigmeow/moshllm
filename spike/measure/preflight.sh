#!/usr/bin/env bash
# Phase 0 preflight: start the spike, confirm it is reachable, and print the
# exact environment Claude Code needs.
#
# Leave this running. Use a second terminal for Claude Code and a third for
# outage.sh.
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
LOGDIR="$REPO/spike/measure/logs"
mkdir -p "$LOGDIR"
LOG="$LOGDIR/spike-$(date +%Y%m%d-%H%M%S).log"

# A stable symlink so outage.sh always knows which log is live.
ln -sfn "$LOG" "$LOGDIR/current.log"

cd "$REPO"

if lsof -nP -iTCP:7345 -sTCP:LISTEN >/dev/null 2>&1; then
  echo "ERROR: something is already listening on 127.0.0.1:7345." >&2
  echo "Find it with:  lsof -nP -iTCP:7345 -sTCP:LISTEN" >&2
  exit 1
fi

echo "Building the spike..."
cargo build -p spike --quiet

echo "Starting the spike; log -> $LOG"
RUST_LOG=info cargo run -p spike --quiet >"$LOG" 2>&1 &
SPIKE_PID=$!
echo "$SPIKE_PID" > "$LOGDIR/spike.pid"

cleanup() {
  echo
  echo "Stopping the spike (pid $SPIKE_PID)..."
  kill "$SPIKE_PID" 2>/dev/null || true
  rm -f "$LOGDIR/spike.pid"
}
trap cleanup EXIT INT TERM

# Wait for the listener rather than sleeping a fixed amount.
for _ in $(seq 1 50); do
  if curl -sf -o /dev/null "http://127.0.0.1:7345/v1/messages" \
       -X POST -H 'content-type: application/json' -d '{}' 2>/dev/null; then
    break
  fi
  # A 4xx/5xx from the spike still proves the listener is up.
  if lsof -nP -iTCP:7345 -sTCP:LISTEN >/dev/null 2>&1; then
    break
  fi
  sleep 0.2
done

if ! lsof -nP -iTCP:7345 -sTCP:LISTEN >/dev/null 2>&1; then
  echo "ERROR: the spike did not come up. Log tail:" >&2
  tail -20 "$LOG" >&2
  exit 1
fi

cat <<'BANNER'

────────────────────────────────────────────────────────────────────────
 Spike is listening on 127.0.0.1:7345
────────────────────────────────────────────────────────────────────────

STEP 1 — In a SECOND terminal, start Claude Code through the spike:

    export ANTHROPIC_BASE_URL=http://127.0.0.1:7345
    claude

STEP 2 — Before measuring anything, send one trivial prompt (e.g. "say ok").

  This is the real preflight. You authenticate with a Pro/Max subscription,
  and it is not established that Claude Code will send subscription
  credentials to a custom ANTHROPIC_BASE_URL at all.

    - Got a normal reply      -> credentials pass through. Continue to STEP 3.
    - Got an auth error (401) -> STOP. Subscription auth does not survive the
                                 base-URL override. That is a Phase 0 finding
                                 that blocks the design, not a script bug.
                                 Record it and stop measuring.

STEP 3 — In a THIRD terminal, run the measurements:

    ./spike/measure/outage.sh 60
    ./spike/measure/outage.sh 120
    ./spike/measure/outage.sh 300
    ./spike/measure/outage.sh 600

  Before each: give Claude Code a prompt long enough to stream for longer
  than the outage you are about to inject, e.g.

    Write a 2000-word essay on the history of the transistor.

  Start the outage while it is actively streaming.

Ctrl-C here when you are done — it stops the spike.
────────────────────────────────────────────────────────────────────────

BANNER

# Stream the spike log so this terminal shows what the proxy is doing.
tail -f "$LOG"

#!/usr/bin/env bash
# Projection lag under sustained write load.  tools/k6/run-lag.sh [rate=500] [seconds=30]
# Samples `./x lag` (both seat-map groups) every ~2s during the run and until lag drains to 0.
# Needs `./x up` (the on-sale waiting room gate must be OFF) and k6 on PATH.
set -euo pipefail
cd "$(dirname "$0")/../.."
RATE="${1:-500}"; SECS="${2:-30}"
PID="lag-$(date +%s)"
pnpm exec tsx tools/scripts/src/seed-performance.ts "$PID" 1 $((RATE * SECS + 100))
sleep 5
LAG_RATE=$RATE LAG_SECONDS=$SECS PERFORMANCE_ID=$PID k6 run --quiet tools/k6/lag.js > /tmp/lag-k6.out 2>&1 &
K6=$!
t0=$(date +%s)
while kill -0 $K6 2>/dev/null; do
  echo "t=$(( $(date +%s) - t0 ))s lag: $(./x lag | rg -o 'total lag: [0-9]+' | tr '\n' ' ')"
done
wait $K6 || true
rg "http_req_duration|http_reqs|checks_succeeded|dropped_iterations" /tmp/lag-k6.out
# Writer backlog: projector lag (below) cannot see commands still waiting for seat-writer. Time until
# every accepted hold is a SeatsHeld in events.v1 (the ground truth).
ACCEPTED=$(rg -o 'http_reqs[. ]+: +[0-9]+' /tmp/lag-k6.out | rg -o '[0-9]+$')
t1=$(date +%s)
pnpm exec tsx tools/scripts/src/tally-events.ts "$PID" "$ACCEPTED" 600000 || echo "WRITER DID NOT CATCH UP"
echo "writer caught up $(( $(date +%s) - t1 ))s after load ended (accepted=$ACCEPTED)"
# Projectors: a leftover backlog from earlier runs can make "drain to 0" take hours, so report the lag
# now and the drain rate over 10s instead of waiting for zero.
l1=$(./x lag | rg -o 'total lag: [0-9]+' | rg -o '[0-9]+' | tr '\n' ' '); sleep 10
l2=$(./x lag | rg -o 'total lag: [0-9]+' | rg -o '[0-9]+' | tr '\n' ' ')
echo "projector lag (postgres redis) now: $l1 -> 10s later: $l2   (t=$(( $(date +%s) - t0 ))s, load ended ~${SECS}s)"

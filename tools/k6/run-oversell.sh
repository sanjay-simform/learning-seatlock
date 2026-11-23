#!/usr/bin/env bash
# Oversell proof: seed a fresh performance, race N VUs for seat A-1, verify from events.v1.
#   tools/k6/run-oversell.sh [vus=200]     (needs `./x up`; k6 on PATH)
set -euo pipefail
cd "$(dirname "$0")/../.."
VUS="${1:-200}"
PID="oversell-$(date +%s)"
pnpm exec tsx tools/scripts/src/seed-performance.ts "$PID" 2 5
sleep 3 # let the writer apply the seed before the race
OVERSELL_VUS="$VUS" PERFORMANCE_ID="$PID" k6 run --quiet tools/k6/oversell.js
pnpm exec tsx tools/scripts/src/tally-events.ts "$PID" "$VUS" 30000

#!/usr/bin/env bash
# Telemetry ingest benchmark: ./tools/scripts/bench-ingest.sh <go|node> <runid> [runs=3]
# Needs infra up (Kafka, Postgres) and KAFKA_BROKERS/POSTGRES_URL exported (see .env.example). Ports: go 3005/50051, node 3006.
# Per run: starts the server on a run-scoped topic, drives apps/telemetry/cmd/loadgen (64 conns, batch 50, 30s, 2000 sessions,
# 50 bots), samples server RSS (ps) and CPU% (/proc utime+stime delta) once per second, prints one line per run.
# Cleanup (topic + schema) is manual; see roadmap "Phase 7 - telemetry ingest benchmark".
set -euo pipefail
kind=$1 id=$2 runs=${3:-3}
root=$(cd "$(dirname "$0")/../.." && pwd)
export GOTOOLCHAIN=local
pid='' lg=''
cleanup() { for p in $lg $pid; do kill -TERM "$p" 2>/dev/null || true; done; }
trap cleanup EXIT
trap 'exit 130' INT TERM # exit runs the EXIT trap
(cd "$root/apps/telemetry" && go build -o /tmp/telemetry-bench-bin ./cmd/telemetry && go build -o /tmp/loadgen-bench-bin ./cmd/loadgen)
for n in $(seq 1 "$runs"); do
  topic=seatlock.telemetry.bench.$kind.$id.$n
  if [[ $kind == go ]]; then
    url=http://127.0.0.1:3005/v1/events
    TELEMETRY_TOPIC=$topic TELEMETRY_PG_SCHEMA=t_bench_${id}_$n LOG_DIR=/tmp/telemetry-bench-logs /tmp/telemetry-bench-bin >/dev/null 2>&1 &
  else
    url=http://127.0.0.1:3006/v1/events
    BENCH_TOPIC=$topic BENCH_PORT=3006 node --import tsx "$root/tools/scripts/src/bench-node-ingest.ts" >/dev/null 2>&1 &
  fi
  pid=$!
  healthy=0
  for _ in $(seq 1 60); do curl -sf "${url%/v1/events}/health" >/dev/null && { healthy=1; break; }; sleep 0.5; done
  ((healthy)) || { echo "bench-ingest: $kind server not healthy after 30s (run $n)" >&2; exit 1; }
  /tmp/loadgen-bench-bin -url "$url" -sessions 2000 -bots 50 -batch 50 -duration 30s -concurrency 64 -json >/tmp/loadgen-bench-$kind-$n.json &
  lg=$!
  ticks=$(getconf CLK_TCK); prev=0; rss_max=0; rss_sum=0; cpu_sum=0; k=0
  while kill -0 $lg 2>/dev/null; do
    sleep 1
    read -r t < <(awk '{print $14+$15}' /proc/$pid/stat)
    rss=$(ps -o rss= -p $pid | tr -d ' ')
    [[ $prev -ne 0 ]] && { cpu_sum=$((cpu_sum + (t-prev)*100/ticks)); k=$((k+1)); }
    prev=$t; rss_sum=$((rss_sum+rss)); ((rss>rss_max)) && rss_max=$rss || true
  done
  echo "run=$n $(cat /tmp/loadgen-bench-$kind-$n.json | tr -d '\n') cpuAvgPct=$((cpu_sum / (k>0?k:1))) rssPeakMB=$((rss_max/1024)) rssAvgMB=$((rss_sum/(k+1)/1024))"
  lg=''
  kill -TERM $pid; wait $pid 2>/dev/null || true
  pid=''
done

#!/usr/bin/env bash
# seatlock dev CLI. Grows one subcommand per phase; keep it boring shell.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")"

usage() {
  cat <<'USAGE'
./x <command>

context (ripwire first — project hard rule)
  map                    ranked architecture map, budgeted to ~3k tokens. START HERE when cold
  task <description>     task lens: ranked signatures framed for what you are about to change
  find <term>            literal search + enclosing symbol (ripwire), falls back to rg
  callers <Symbol>       who calls Symbol
  body <Symbol>          full source of Symbol

repo
  check                  lint + typecheck + tests on affected projects (base: $NX_BASE, else
                          main if it exists, else master). Integration specs need infra +
                          queues up and ports 3002-3004 free
  lag [group]            per-partition + total consumer-group lag on seatlock.events.v1
                          (default group: seatlock.projector.seatmap)
  up [--no-seed]         idempotent: Compose infra+queues, then every service natively (skips ones whose
                          port is already bound), waits for health, seeds demo shows if none exist.
                          Web: http://localhost:4200. Logs: logs/dev-<name>.out
  down [--infra]         stop the native services (+ Compose infra/queues with --infra)
  dlq [requeue <queue>]  list RabbitMQ dead letters (hold.expire|notify.email) / move them back to the work queue
  help                   this

Not implemented yet: trace, logs, topics, replay.
USAGE
}

need_ripwire() { command -v ripwire >/dev/null || { echo "ripwire not on PATH" >&2; exit 1; }; }

# --legend=compact drops ~3-5KB of prose legend per call. Never call ripwire without it.
rw() { ripwire . --legend=compact "$@"; }

cmd=${1:-help}; shift || true
case "$cmd" in
  map)
    need_ripwire
    rw --max-tokens=3000
    ;;
  task)
    [[ $# -ge 1 ]] || { echo "usage: ./x task <description of the change>" >&2; exit 2; }
    need_ripwire
    rw --for="$*"
    ;;
  find)
    [[ $# -eq 1 ]] || { echo "usage: ./x find <term>" >&2; exit 2; }
    need_ripwire
    # ripwire gives the enclosing symbol, not just the line. rg only if it finds nothing.
    out=$(rw --grep="$1" 2>/dev/null || true)
    # leading space matters: unindexed_hits="0" would otherwise match
    if [[ -n $out && $out != *' hits="0"'* ]]; then
      printf '%s\n' "$out"
    else
      echo "-- no ripwire hit, falling back to rg --" >&2
      rg -n --hidden -g '!.git' -- "$1" || echo "no matches"
    fi
    ;;
  callers)
    [[ $# -eq 1 ]] || { echo "usage: ./x callers <Symbol>" >&2; exit 2; }
    need_ripwire
    rw --callers="$1"
    ;;
  body)
    [[ $# -eq 1 ]] || { echo "usage: ./x body <Symbol>" >&2; exit 2; }
    need_ripwire
    rw --top-k=0 --expand="$1"
    ;;
  check)
    [[ -f package.json ]] || { echo "workspace not scaffolded yet (Phase 1)" >&2; exit 1; }
    # Nx defaults the affected base to `main`; this repo's default branch is `master`.
    NX_BASE="${NX_BASE:-$(git rev-parse --verify -q main >/dev/null && echo main || echo master)}"
    export NX_BASE
    pnpm nx affected -t lint typecheck test
    ;;
  lag)
    pnpm exec tsx tools/scripts/src/lag.ts "$@"
    ;;
  dlq)
    pnpm exec tsx tools/scripts/src/dlq.ts "$@"
    ;;
  help|-h|--help) usage ;;
  up)
    seed=1; [[ ${1:-} == --no-seed ]] && seed=0
    mkdir -p logs
    docker compose --profile infra --profile queues up -d --wait
    # name:port:start-command. A bound port means it is already running: never start a second copy
    # (seat-writer/workflow are single writers per partition).
    svcs=(
      "seat-writer:3004:pnpm nx run @seatlock/seat-writer:serve"
      "projector:3002:pnpm nx run @seatlock/projector:serve"
      "workflow:3003:pnpm nx run @seatlock/workflow:serve"
      "realtime-gateway:3001:pnpm nx run @seatlock/realtime-gateway:serve"
      "api-gateway:3000:pnpm nx run @seatlock/api-gateway:serve"
      "telemetry:3005:pnpm nx run @seatlock/telemetry:serve"
      # plain `nx run web:dev` would bind :3000 (api-gateway's port), so call next directly
      "web:4200:cd apps/web && ../../node_modules/.bin/next dev -p 4200"
    )
    bound() { ss -ltn "sport = :$1" 2>/dev/null | tail -n +2 | grep -q .; }
    set -a; eval "$(rg '^(KAFKA_BROKERS|POSTGRES_URL|TELEMETRY_[A-Z_]+)=' .env.example)"; set +a  # telemetry has no defaults
    for e in "${svcs[@]}"; do
      name=${e%%:*}; rest=${e#*:}; port=${rest%%:*}; run=${rest#*:}
      if bound "$port"; then echo "$name: already up (:$port)"; continue; fi
      echo "$name: starting (:$port)"
      setsid nohup bash -c "$run" > "logs/dev-$name.out" 2>&1 < /dev/null &
      echo $! >> logs/dev.pids   # setsid leader: its pid is the process-group id `down` kills
    done
    for e in "${svcs[@]}"; do
      name=${e%%:*}; rest=${e#*:}; port=${rest%%:*}
      for _ in $(seq 1 90); do bound "$port" && break; sleep 2; done
      bound "$port" || { echo "$name: NOT listening on :$port after 180s, see logs/dev-$name.out" >&2; exit 1; }
    done
    if (( seed )); then
      have=$(curl -s http://127.0.0.1:3000/api/performances || true)
      for spec in "demo 8 10" "gala-night 8 10" "jazz-night 6 12"; do
        set -- $spec
        if [[ $have == *"\"performanceId\":\"$1\""* ]]; then echo "seed $1: exists"; else pnpm exec tsx tools/scripts/src/seed-performance.ts $spec; fi
      done
    fi
    echo; echo "ready: http://localhost:4200   (ops: /ops, api docs: http://localhost:3000/api/docs)"
    ;;
  down)
    # Kill whole process groups: killing only the port's listener leaves the `nx serve` parent, which blocks
    # or respawns the next run. Then sweep stragglers (older sessions) by pattern, then by port.
    if [[ -f logs/dev.pids ]]; then
      while read -r pg; do kill -- "-$pg" 2>/dev/null || true; done < logs/dev.pids
      rm -f logs/dev.pids
    fi
    pkill -f 'nx/dist/bin/nx.js run @seatlock/[a-z-]+:(serve|dev)' || true
    pkill -f 'pnpm.mjs nx run @seatlock/[a-z-]+:(serve|dev)' || true
    pkill -f 'next dev -p 4200' || true
    sleep 2
    for p in 4200 3000 3001 3002 3003 3004 3005 50051; do fuser -k "$p/tcp" >/dev/null 2>&1 || true; done
    echo "native services stopped"
    if [[ ${1:-} == --infra ]]; then docker compose --profile infra --profile queues down; fi
    ;;
  *) echo "unknown command: $cmd" >&2; usage >&2; exit 2 ;;
esac

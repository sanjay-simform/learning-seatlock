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
  dlq [requeue <queue>]  list RabbitMQ dead letters (hold.expire|notify.email) / move them back to the work queue
  help                   this

Phase 1 adds: up, down, trace, logs, topics, replay.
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
  *) echo "unknown command: $cmd" >&2; usage >&2; exit 2 ;;
esac

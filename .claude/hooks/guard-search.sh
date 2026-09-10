#!/usr/bin/env bash
# PreToolUse(Bash) guard: enforce ripwire -> rg -> (nothing). Blocks plain grep/find
# when used as a leading command. Piped filtering (cmd | grep x) stays allowed, and
# quoted text is stripped first so 'git commit -m "use find"' is not a false positive.
set -uo pipefail

cmd=$(jq -r '.tool_input.command // ""' 2>/dev/null) || exit 0
[[ -z ${cmd} ]] && exit 0

# Blank out quoted spans; only unquoted command positions should match.
probe=${cmd}
probe=$(printf '%s' "${probe}" | sed -E "s/'[^']*'/''/g; s/\"[^\"]*\"/\"\"/g")

anchor='(^|[;&]|\|\|)[[:space:]]*(sudo[[:space:]]+)?'

if [[ ${probe} =~ ${anchor}(grep|egrep|fgrep)[[:space:]] ]]; then
  echo "BLOCKED: plain grep as a leading command (project hard rule)." >&2
  echo "  structural context -> ./x map   |   find a symbol -> ./x find <term>" >&2
  echo "  literal text       -> rg <pattern>" >&2
  echo "  filtering output   -> allowed after a pipe, e.g. 'docker ps | grep kafka'" >&2
  exit 2
fi

if [[ ${probe} =~ ${anchor}find[[:space:]] ]]; then
  echo "BLOCKED: find (project hard rule)." >&2
  echo "  list files -> rg --files -g '<glob>'   |   structure -> ./x map" >&2
  exit 2
fi

exit 0

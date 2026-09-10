---
description: Orient in this repo fast — state, rules and architecture map, minimum tokens
---

Do this in order, and stop as soon as you can answer the user's actual question:

1. Read `CLAUDE.md` § STATE and § HARD RULES (already in context — do not re-read the whole file).
2. Run `./x map` for the ranked architecture map.
3. Read exactly ONE row of § CONTEXT ROUTING that matches the task at hand. Not all of them.
4. If a specific service is involved, read that app's own `CLAUDE.md`.

Then state, in under 10 lines: current phase, what exists, what the user's task touches, and the
invariants that constrain it. Do not restate the stack table. Do not read source files yet — use
`./x task "<the change>"` when you are ready to write code.

Note: `.claude/` is a dot-directory, so ripwire does not index it. The routing table in `CLAUDE.md`
is the only way to find the rules files.

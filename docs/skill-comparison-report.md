# superpowers-extended-cc vs mattpocock/skills — workflow comparison

Two parts: (1) a static comparison of the skill files themselves, (2) a real, empirical
run — both packs independently implemented the same feature end-to-end (brainstorm/research →
plan/spec → implement → TDD → review → commit) in isolated git worktrees against the live
seatlock stack (real Kafka/Postgres/Redis), with actual token usage measured from the session.

Task used for the real run: **projection lag measurement** (`./x lag [group]`) — Phase 3
("read side") scope from `roadmap.md`, medium-sized: one new module in `libs/messaging`, CLI
wiring in `tools/scripts`, tests against a live Kafka broker. Both agents started from the same
commit (`e7a2199`), worked in `isolation: worktree`, had no human available to ask mid-task, and
were told to make reasonable calls autonomously.

---

## Part 1 — static comparison (reading the skill files)

### Stage-by-stage coverage

| Stage | superpowers-extended-cc | mattpocock/skills |
|---|---|---|
| Router | `using-superpowers` — fires on **every message**, hard mandate | `ask-matt` — a lookup map, user-invoked, not forced |
| Brainstorm | `brainstorming` (304 ln) — Spike/Bounded/Architectural classifier, hard approval gate | `grilling` + `grill-with-docs` (36 ln) — adaptive "frontier" Q&A over a design tree, no fixed ceremony |
| Plan/spec | `writing-plans` (413 ln) — rigid header schema, `.tasks.json`, per-task AC/Verify blocks | `to-spec` + `to-tickets` (~100 ln) — fixed template, splits into tracer-bullet tickets |
| Implement | `subagent-driven-development` (608 ln) — fresh subagent/task, 2-stage review, 5-round fix loop w/ model escalation, ledger recovery | `implement` (15 ln) — "TDD at seams, typecheck, full suite once, review, commit" |
| Test | `test-driven-development` (320 ln) — "Iron Law," delete-and-restart on violation | `tdd` + satellites (38 ln) — seams concept, 3 named anti-patterns, same red-before-green rule, far less ceremony |
| Review | `requesting-`/`receiving-code-review` (300 ln) — single reviewer subagent + separate "how to take feedback" skill | `code-review` (88 ln) — **two parallel sub-agents**, fixed axes (Standards incl. a baked-in 12-item Fowler smell list, vs Spec), never merged |
| Commit/finish | `finishing-a-development-branch` (226 ln) — verify → detect state → 3 options → cleanup | **no equivalent.** `implement` ends with one line: "commit to the current branch." `git-guardrails` only *blocks* destructive commands |
| Worktree isolation | `using-git-worktrees` (176 ln) — mandatory | none |

Total workflow-skill weight: **~3,191 lines (superpowers) vs ~716 lines (mattpocock)**, ~4.5×
(understates it further — superpowers also loads satellite prompt templates on top).

### Verdicts by dimension (predicted from file content, before running anything)

- **Token efficiency**: predicted mattpocock wins — much less prose, no per-message router tax.
- **Task/output quality**: predicted superpowers wins for long, multi-task, unattended runs
  (capped fix-loop, model escalation, hard-to-skip review). mattpocock adequate for
  single-session/single-ticket work, no round cap or re-review protocol.
- **Code standards enforcement**: predicted mattpocock wins — named, fixed Fowler-smell baseline
  in `code-review`. superpowers enforces *that* review happens, not a specific smell rubric.
- **Flexibility to unclear requirements**: predicted mattpocock wins — `grilling`'s frontier-based
  interview scales ceremony to actual uncertainty; superpowers' path classifier is coarser and
  front-loaded.
- **Rigidity vs overhead**: mattpocock's own README states it explicitly — it rejects "owning the
  process" the way GSD/BMAD/Spec-Kit (and superpowers) do. superpowers = better guardrails, worse
  tax on simple tasks.
- **Subagent/parallelism**: superpowers has a much more developed orchestration framework
  (model-tier rules, parallel-dispatch bounds). mattpocock uses subagents surgically (review only).
- **Gaps**: superpowers has nothing like mattpocock's Fowler baseline, domain-glossary persistence
  (`CONTEXT.md`/ADRs), or `wayfinder` foggy-effort mode. mattpocock has no commit/PR/cleanup
  workflow and no ledger-based recovery across context compaction.

---

## Part 2 — real run: token usage, quality, actual bug

### Token totals (measured from actual `Agent` tool usage, not estimated)

| | Top-level agent | + dispatched subagents | **Total** |
|---|---|---|---|
| **superpowers** | 162,495 | 221,172 (2 subagents: implement/TDD, review) | **383,667** |
| **mattpocock** | 192,490 | 221,248 (3 subagents: research, review ×2) | **413,738** |

**superpowers used ~7.3% fewer tokens in this actual run** — the opposite of the static
file-length prediction (mattpocock's files are ~4.5× shorter). Most of the cost in both runs is
tool calls / file reads / real Kafka round-trips during implementation and verification, not
skill-prose overhead. The static comparison's "mattpocock is more token-efficient" prediction did
not hold for a single medium task — it may still hold at larger scale (superpowers'
per-message router tax and heavier orchestration machinery are amortized differently over a
bigger multi-task plan, which this task was deliberately too small to exercise).

### Per-stage subagent tally

**superpowers:**

| Stage | Subagents | Tokens |
|---|---|---|
| Brainstorm | 0 (done inline, bounded path) | 0 |
| Plan | 0 (bounded path skips a plan doc) | 0 |
| Implement + TDD | 1 | 120,644 |
| Review | 1 | 100,528 |
| Verification / commit | 0 (done directly) | 0 |

**mattpocock:**

| Stage | Subagents | Tokens |
|---|---|---|
| Research | 1 | 82,760 |
| Spec | 0 (written directly) | 0 |
| Implement / TDD | 0 (written directly) | 0 |
| Review (Standards + Spec axes) | 2 | 68,501 + 69,987 = 138,488 |
| Commit | 0 | 0 |

### One-shot vs iterative

Both were one-shot on the TDD core — red (module not found) → green on first real implementation
attempt, no debugging loop on the Kafka admin calls themselves.

Differences were entirely post-implementation, at the review stage:

- **superpowers**: 0 fix rounds. Reviewer reported 0 Critical/Important findings; only
  pre-existing/unrelated minors noted (no Nx `typecheck` target on `@seatlock/scripts`,
  `./x check`'s `main` vs `master` ref mismatch — both confirmed unrelated to the diff).
- **mattpocock**: 1 fix round triggered by review, 5 real findings addressed:
  1. Integration test misplaced relative to `testing.md`'s literal wording → renamed
     `consumer-lag.integration.spec.ts`.
  2. Duplicated a `brokers()` helper instead of reusing `apps/seat-writer/test/test-helpers.ts`,
     and didn't use `TEST_RUN_ID` for topic isolation → switched to `testRunId()`-based topic
     naming (duplication itself kept, with a comment explaining Nx tags forbid `type:infra`
     importing from an app's test dir).
  3. **A real correctness bug** (see below) — admin errors were being swallowed → fixed.
  4. Missing test case (consumer fully caught up → lag 0) → added.
  5. Unrelated `pnpm-workspace.yaml` change (a `pnpm approve-builds` side effect) → excluded from
     the commit, not fixed in code (scope cleanup).

  One flagged Nx-tag "violation" was a confirmed false positive (tags apply at package level,
  unchanged and correct) — noted as such, not "fixed."

### The bug — independently verified by reading both diffs

Both implementations wrote near-identical `listCommittedOffsets` logic. The hard case: what
should happen when the Kafka admin API returns an **error** on the consumer-group entry — is that
a real failure (auth error, broker issue) or just "this group has never committed anything"?

**mattpocock's first draft had this bug.** Its own review caught it; the committed fix:

```ts
const group = result[0];
if (group?.error) {
  reject(group.error);
  return;
}
```

The fix is backed by an empirical check (comment in the code): a never-committed group returns
*no* error, only sentinel offsets (`-1001`) — so rejecting on `group.error` is safe and correct.

**superpowers' code still has this bug**, uncaught by its own reviewer (which reported 0
findings):

```ts
const groupResult = resultList[0];
if (!groupResult || groupResult.error) {
  resolve(new Map());
  return;
}
```

This silently treats a real admin error (e.g. an auth failure) identically to "group hasn't
started yet" — swallowing failures instead of surfacing them. The justifying comment in the code
is reasoned, not verified ("a group that has never consumed anything returns an error on the
group entry itself — treat as nothing committed"); mattpocock's agent actually tested this
empirically before writing the equivalent code, superpowers' agent asserted it.

**This is a confirmed, concrete correctness defect in the superpowers-produced commit**, caught by
the parent (this) session cross-reading both diffs, not caught by superpowers' own single-pass
review subagent.

### Diff size / scope discipline

| | Files | Insertions | Notes |
|---|---|---|---|
| superpowers | 6 | 269 | leaner — skipped a spec doc (bounded-path shortcut) |
| mattpocock | 7 | 402 | includes a 117-line spec doc (`docs/specs/projection-lag-measurement.md`) from `to-spec` |

Both: kept Kafka access behind `libs/messaging` (no raw client leak), wired `./x lag`, tested
against the real live broker (no mocking, no sleep-based waits), identified and excluded the same
unrelated `pnpm-workspace.yaml` artifact rather than committing it, both hit and correctly
diagnosed as out-of-scope the same pre-existing, unrelated environment issues (Nx `typecheck`
target gap on `@seatlock/scripts`; one branch also independently hit a pre-existing
`kill-the-writer.spec.ts` flake under shared live infra, correctly identified as unrelated cross-worktree
topic/offset collision, not touched).

### Artifacts

- superpowers branch: `worktree-agent-a1263d3d33c9684db`, commit `a6fdda3` —
  `feat(messaging): add per-partition consumer-group lag measurement`
- mattpocock branch: `worktree-agent-ac34111965401c8ce`, commit `1f25c6c` —
  `feat(messaging): add projection lag measurement (./x lag)`
- Worktrees left in place at `.claude/worktrees/agent-a1263d3d33c9684db` and
  `.claude/worktrees/agent-ac34111965401c8ce` for direct inspection.

---

## Bottom line

- **Fewer tokens on this run**: superpowers (383,667 vs 413,738) — a modest ~7.3% edge, contrary
  to the static file-size prediction. Don't generalize this to "superpowers is always cheaper" —
  this was a deliberately medium, single-ticket task; superpowers' heavier machinery
  (ledger, multi-round fix loop, model escalation, worktree/finish ceremony) exists for larger,
  multi-task, unattended runs this task was too small to exercise.
- **Better output on this run**: mattpocock. Its two-axis parallel review caught and fixed a real
  bug that superpowers' single merged-pass reviewer missed, for a modest extra token cost (3
  subagents vs 2). superpowers produced a leaner diff and a "spotless" review report, but the
  spotlessness reflects reviewer coverage gaps, not actual code correctness — a real defect
  shipped in that commit.
- **Process shape**: superpowers front-loaded less ceremony (no spec doc, no dedicated research
  subagent, bounded-path brainstorm resolved inline) and back-loaded review into one merged
  spec+quality pass. mattpocock front-loaded a research + written-spec step and back-loaded review
  into two independently-reasoning passes — which is exactly what surfaced the extra bug.
- **Static prediction vs reality**: the file-content-only analysis (Part 1) correctly predicted
  mattpocock's sharper code-standards mechanism and superpowers' heavier process, but got the
  token-efficiency and "better output" calls backwards for this specific run size — evidence that
  skill-file line count is a weak proxy for either actual session cost or output quality on a
  single medium task, and that dual-axis independent review is a real, measurable quality lever
  this task size was able to prove out.

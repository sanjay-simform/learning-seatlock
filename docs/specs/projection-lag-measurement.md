# Spec: Projection lag measurement

**Adaptation note:** the `to-spec` skill assumes a project issue tracker (`docs/agents/issue-tracker.md`)
and a `ready-for-agent` triage label. Neither exists in this repo (no tracker is configured — see
`.claude/rules/decisions.md` #35, no CI/tracker). This spec is kept as a local record under
`docs/specs/` instead of being published anywhere, per the task's instruction to adapt minimally
when the skill assumes infrastructure that isn't present. No interview was run; this synthesizes
the roadmap line item (`roadmap.md` Phase 3, "lag measurement") plus the codebase conventions found
during research.

## Problem Statement

As the person operating seatlock, I have no way to see how far behind the projector's Kafka
consumer group is relative to the events actually produced. `.claude/rules/infra.md` already
promises `./x lag` reads from the log directory plus the broker CLIs, and `event-sourcing.md` treats
"is this projection caught up" as a routine, answerable question — but today the only way to find
out is to shell into Kafka directly, which the project's own hard rules forbid outside
`libs/messaging`.

## Solution

A `getConsumerLag()` function in `libs/messaging`, the only place allowed to hold a raw Kafka
client, that computes per-partition lag (high-watermark offset − committed offset) for a given
consumer group against a given topic, plus a total across partitions. Exposed as `./x lag [group]`,
defaulting to `seatlock.projector.seatmap` (the projector's seat-map consumer group) against
`seatlock.events.v1`, printing a per-partition table and the total.

## User Stories

1. As the operator, I want to run `./x lag` with no arguments, so that I get the seat-map
   projector's lag by default without having to remember its exact consumer-group name.
2. As the operator, I want to run `./x lag <group>` with an explicit group name, so that I can
   check any other consumer group's lag (e.g. a future projection, or a `./x replay` in progress)
   without a code change.
3. As the operator, I want per-partition output (partition, high-watermark offset, committed
   offset, lag), so that I can tell whether lag is spread evenly or concentrated on one hot
   partition.
4. As the operator, I want a total lag figure, so that I get a single number for "is the projector
   basically caught up" without doing the arithmetic myself.
5. As the operator, I want a partition that has never committed an offset for this group to be
   reported as fully lagging (committed = 0, lag = high-watermark), not crash the command, so that
   a brand-new or just-reset consumer group is still a valid thing to query.
6. As a developer extending this later (e.g. wiring `./x lag` into a health check), I want the
   underlying computation available as a typed function from `@seatlock/messaging`, not only as CLI
   text output, so that it can be reused without re-implementing Kafka admin calls.

## Implementation Decisions

- New file in `libs/messaging` (tag `type:infra`, matching `ensure-topics.ts` and
  `replay-partition.ts`) exporting `getConsumerLag(options: { brokers: string; groupId: string;
  topic: string }): Promise<ConsumerLag>`, where `ConsumerLag = { partitions:
  PartitionLag[]; total: number }` and `PartitionLag = { partition: number; highWaterMarkOffset:
  number; committedOffset: number; lag: number }`.
- Implementation uses the existing `AdminClient` shim (`./confluent-kafka.js`), the same client
  already used by `ensure-topics.ts` — no new dependency, no new client type. Three admin calls:
  `describeTopics` (to enumerate the topic's partitions), `listOffsets` with `OffsetSpec.LATEST`
  per partition for the high-water marks, and `listConsumerGroupOffsets` for the group's committed
  offsets. A partition with no committed offset for the group comes back with a negative sentinel
  offset (verified empirically, not a documented constant) and is treated as committed offset `0`.
  A real admin error for the group (`GroupResults[].error`) is propagated, not swallowed — verified
  empirically that a group which has simply never committed returns no error at all, only sentinel
  offsets, so nothing legitimate is lost by rejecting on it.
- `lag` is clamped to `>= 0` (a negative value from a transient race between the two admin calls is
  reported as `0`, not a negative number — a lagging-behind display is meaningless as a negative).
- Exported from `libs/messaging/src/index.ts` alongside the other lib exports.
- `./x lag [group]` added as a new case in the root `./x` bash dispatcher (matching how `check`
  already calls into `pnpm`), invoking a new `tools/scripts/src/lag.ts` (mirrors
  `create-topics.ts`'s `#!/usr/bin/env -S pnpm exec tsx` shape), which imports `getConsumerLag` and
  `EVENTS_TOPIC`, `consumerGroup` from `@seatlock/messaging`, defaults `group` to
  `consumerGroup('projector', 'seatmap')`, reads `KAFKA_BROKERS` from env with the same
  `localhost:19092` fallback used elsewhere, and prints a per-partition table plus a `total:` line.
- No new topic, no new consumer group, no schema change. Read-only against existing Kafka admin
  metadata — does not touch Postgres, Redis, or any service process.

## Testing Decisions

- Primary seam: `getConsumerLag()` itself, tested as a **live-Kafka integration test** in
  `libs/messaging/src/lib/consumer-lag.integration.spec.ts` (per `testing.md` layer 2 — real broker
  on host port 19092, no Testcontainers, no mocks). Prior art: `apps/seat-writer/test/
  kill-the-writer.spec.ts` and its `test-helpers.ts` (`brokers()`, `testRunId()`) for the isolation
  pattern — this feature reuses a `TEST_RUN_ID`-scoped throwaway topic name and a dedicated test
  consumer group per case so the test never reads real `seatlock.events.v1` /
  `seatlock.projector.seatmap` state. `brokers()`/`testRunId()` are duplicated locally rather than
  imported, because Nx tags forbid a `type:infra` lib test depending on a `type:app`'s test
  directory (`conventions.md`'s dependency table) — two lines, not worth a shared test-utils lib.
  - Case 1: producing N messages to a fresh topic/partition, with no consumer having committed
    anything, reports `committedOffset: 0`, `lag: N` for that partition, `total: N`.
  - Case 2: after a consumer commits partway through, lag reflects the remainder
    (`highWaterMarkOffset - committedOffset`).
  - Case 3 (idempotency-adjacent — cheap to add, high value): after the consumer catches all the
    way up, lag is `0`.
  - No `sleep`-based waits (`testing.md`): every assertion follows a direct admin-API response, not
    a timing guess.
- `./x lag` itself (`tools/scripts/src/lag.ts`) is a thin print wrapper with no independent test,
  matching the precedent of `create-topics.ts` (also untested, also a thin CLI wrapper over a
  tested `libs/messaging` function). Testing the underlying function is testing the command.
- No aggregate/domain-layer test applies — this feature touches no aggregate.

## Out of Scope

- Checkpoints, rebuild-from-zero tooling, or a Redis-vs-Postgres projection comparison (the rest of
  Phase 3's "Read side" scope) — explicitly excluded per this task's brief.
- `./x replay` (mentioned alongside `./x lag` in the rules but not yet implemented) — not built here;
  only referenced as prior art for how a future command would share the same `AdminClient` pattern.
- Any alerting/threshold behavior ("fail if lag > N") — the roadmap only asks to *see* lag, not
  gate on it. No observability stack per the project's hard rule.
- Historical/trend lag (e.g. `tools/k6/lag.js`'s "lag under sustained write load" scenario) — that's
  a k6 load scenario for a later phase, not this CLI's job.

## Further Notes

`libs/messaging` had no `AdminClient`-based *offset-reading* precedent before this — only
topic-creation (`ensure-topics.ts`) and a manually-assigned consumer's `queryWatermarkOffsets`
(`replay-partition.ts`, used for a single partition the caller already owns). This is the first use
of `listOffsets`/`listConsumerGroupOffsets` for read-only introspection across an entire topic's
partitions for an arbitrary group, and is the natural shared building block for the not-yet-built
`./x replay` too (noted, not built).

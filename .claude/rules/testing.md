# Testing

Vitest everywhere. Three layers, each with a distinct job. If a claim about behaviour has no test,
it is not a claim — it is a guess.

## 1. Aggregate specs (`libs/domain`) — the primary layer

Pure given/when over events, using the generic `specFor` helper in
`libs/domain/src/testing/machine-spec.ts` (every aggregate exposes `{initial, decide, apply}`,
so one helper covers all of them — seat-map today, saga/waiting-room later). No infra, no mocks,
no DI, milliseconds to run.

```ts
const events = specFor(seatMapMachine)
  .given([seatsHeldEvent({ seatIds: ['A-12'], holdId: 'h1' })])
  .when(holdSeatsCommand({ seatIds: ['A-12'], holdId: 'h2' }));

expect(events).toEqual([{ type: 'SeatsHeldRejected', reason: 'SEAT_NOT_AVAILABLE', ... }]);
```

Every rejection path needs a spec. Oversell is prevented here first and proven under load later.

## 2. Integration / e2e (`apps/*/test`)

Runs against **live Compose infra** (`./x up infra`), not Testcontainers. Real Kafka, Redis,
Postgres. Covers what only breaks in the real thing:

- command → event → projection → read model, end to end
- replay: drop a read model, reset the group, rebuild, assert identical state
- redelivery: publish the same event twice, assert the projection is unchanged
- writer restart mid-flight: assert no oversell and no lost command

Isolation: each test run gets a unique topic/keyspace prefix from `TEST_RUN_ID`, so runs never
collide and cleanup is a prefix drop.

## 3. Load / concurrency (`tools/k6`)

k6 scenarios, parameterised by `SEAT_PROFILE` (`theatre` | `arena` | `stadium`):

| Scenario | Proves |
|---|---|
| `oversell.js` | N users, 1 seat → exactly 1 success, N-1 rejections. **The** correctness test |
| `onsale.js` | burst arrival → waiting-room admission, queue fairness, latency percentiles |
| `firehose.js` | telemetry throughput, Go vs Node comparison |
| `lag.js` | projection lag under sustained write load |

Record results in the phase's section of `roadmap.md`. Numbers, not adjectives.

## Rules

- Never assert on log output as a substitute for asserting on state.
- Never `sleep` to wait for an async effect. Poll a condition with a timeout, or use the
  `./x await-projection` helper.
- A flaky test is a broken test. Fix the race or delete the test — never retry it.
- `./x check` = lint + typecheck + unit. Run before every commit.

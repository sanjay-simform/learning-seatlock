# stream-lab

Standalone fleet-GPS pipeline that sustains ~1k pings/s on RabbitMQ, with a live UI. **Unrelated to seatlock**: imports none of its libs,
tags `scope:lab`, every broker object prefixed `stream-lab.` (shared dev RabbitMQ :5672, default `RABBITMQ_URL`). Design: `docs/events-1k-experiment-design.md`.

- Roles (`tsx src/main.ts <role>`): `sim` (1000 vehicles, publisher confirms, rate from control msgs), `aggregator` (per-vehicle latest state, 1s zone counts + p50/p99), `anomaly` (speeding > 90 km/h, stopped > 30s, 30s cooldown), `ui` (ui-feed consumer + HTTP :4201: `/`, `GET /api/sse` 250ms snapshots, `PUT /api/control {rate,burst,slow}`).
- Run: `pnpm nx serve @lab/stream-lab` (all 4 roles), open http://127.0.0.1:4201/. Needs Compose `queues` up.
- Topology (`src/shared.ts`): direct exchange `stream-lab.pings`, routing key `s<vehicle % 4>`; one quorum queue per consumer per shard (`stream-lab.<role>.s<n>`, 12); results queue `stream-lab.out` (TTL 10s, max 10k); fanout `stream-lab.control`. Shards, not the consistent-hash plugin (not installed in our image).
- Per-vehicle order: one consumer per shard queue and handlers chained serially (amqplib delivers to async handlers concurrently otherwise).
- Stress (subagents, one pass each, 2 ran in parallel so contended): kill -9 aggregator+anomaly at 1k/s = 62,039 published / 62,039 acked by each consumer, 0 lost/dup/out-of-order, backlog drained 3-6s; slow anomaly for 180s with 5x bursts = queue 188k msgs (+27MB queue memory, broker 124->294MB), aggregator p99 max 71ms, drained <20s; 50 SSE clients = 21KB/s each, snapshot age p99 5ms, UI RSS flat. Max-rate ramp (alone): 2k/4k/8k/12k/16k pings/s all published and processed with p99 22/29/46/57/59ms, depth 0; at a 20k target the sim publishes only ~18k/s and p99 jumps to 1068ms (sim process is the limit, not the broker). Fixed after the stress run: unguarded `JSON.parse` (ui-feed poison message crash-looped `ui`; bad control message killed sim/anomaly), results from a dead role showed frozen values (now `stale` after 3s: UI shows a dash and "<role> not reporting"), ping queues unbounded (now `x-max-length` 500k per shard, drop-head), SSE clients that stop reading are dropped. Not tested: a browser rendering the page, Raft WAL disk growth, the 10 min run.
- Full QA + stress results (second pass, after fixes): `docs/stream-lab-test-results.md`. Wire data is shape-checked in `logic.ts` (`isPing`, `isOutMsg`, `parseControl`); `JSON.parse` alone accepts `null`/`{}`/arrays.
- Pure logic + test: `src/logic.ts`, `test/logic.spec.ts` (`pnpm exec vitest run --root apps/stream-lab`, no broker).
- E2E: `test/pipeline.e2e.spec.ts` (same vitest command; needs Compose `queues` up; spawns the 4 roles on a free `PORT` under a unique `STREAM_LAB_PREFIX` and deletes its queues/exchanges afterwards).
- Measured (one machine, loadgen = sim on same host): 1k/s for 100s: published 1000/s constant, processed 956-1041/s, p99 max 39ms (median 18), max queue depth 0, snapshot age < 5ms. 5k/s for 6s: p99 29ms, depth 0. Slow consumer (anomaly, 8ms/msg): processes ~490/s, depth grows ~510/s, drains in <20s once off. Not run: the 10 min design criterion.

Gotchas
- UI is a single static `public/index.html` (no Vite build step, like queue-lab): deviates from design Q4 (Vite + TS).
- Stale queues from a stopped run keep accumulating pings (durable, capped at 500k messages per shard queue): delete with `rabbitmqctl delete_queue` or start the consumers.
- Changing a queue's arguments (e.g. max length) makes `assertQueue` fail with PRECONDITION_FAILED on queues created earlier: delete them first.
- `STREAM_LAB_PREFIX` (test-only) isolates parallel runs on one broker.
- Poison messages are nacked without requeue (dropped).

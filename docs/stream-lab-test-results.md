# stream-lab: QA and stress test results

Project: `apps/stream-lab` (fleet GPS pipeline on RabbitMQ, ~1k pings/s, live UI). Design: `events-1k-experiment-design.md`.
Date: 2026-12-01. One machine (12 logical cores, shared with Compose infra and the other projects' broker), load generator on the same host, one pass per scenario unless stated.
Tests were driven by subagents against real processes and the real dev RabbitMQ (isolated by `STREAM_LAB_PREFIX` + port per agent). The "contended" label marks runs where other test agents were loading the same CPU.

## Summary

| Area | Result |
|---|---|
| Design success criterion (1k/s for 10 min, p99 < 500ms, depth flat) | **PASS**: 599 samples, p99 max 53ms, median 18ms, max depth 0 (contended) |
| Max rate | ~18k pings/s sustained (p99 224ms at 18k); at a 20k target the sim publishes ~19k/s and p99 jumps to ~1.1s. The sim process is the limit, not the broker |
| Loss / duplication / ordering across consumer kill -9 | 0 lost, 0 duplicate acks, 0 per-vehicle order regressions (3 runs) |
| Browser UI (real Chrome) | 8/8 checks pass |
| Bugs found by the tests | 7, all fixed (below) |
| Not verified | see "Not verified" |

## 1. Max-rate ramp (alone on the machine, uncontended)

Sim target rate raised in steps, 15s per step, then 5s of SSE snapshots sampled. `pub` = pings published/s (sim), `agg` = processed/s (aggregator), p99 = end-to-end publish to aggregator.

| Target /s | pub /s | agg /s | p99 max (ms) | Queue depth |
|---|---|---|---|---|
| 1,000 | 1,000 | 1,003 | 34 | 0 |
| 2,000 | 2,000 | 2,003 | 50 | 0 |
| 4,000 | 4,000 | 4,015 | 51 | 0 |
| 8,000 | 8,000 | 8,003 | 62 | 0 |
| 12,000 | 12,000 | 11,965 | 77 | 3 |
| 16,000 | 16,000 | 15,970 | 90 | 0 |
| 18,000 | 18,000 | 18,192 | 224 | 0 |
| 20,000 | 19,415 | 18,722 | 1,124 | 0 |
| 24,000 | 18,606 | 18,597 | 1,096 | 0 |
| back to 1,000 | 1,000 | 1,005 | 24 | 0 |

Reading: up to 16k/s the pipeline is flat. From ~18k/s the single-process Node simulator (JSON encode + confirm round trips) stops keeping up, and latency rises without any queue building, so the ceiling measured is the generator. 16x the design target with p99 under 100ms. A faster generator (several sim processes) is needed to find the broker or consumer ceiling.

## 2. Soak: 1k/s for 10 minutes (contended)

599 samples, one per second, from SSE.

| Metric | Value |
|---|---|
| Aggregator p99 max / median / p99-of-p99 | 53 / 18 / 40 ms |
| Max queue depth (all 3 consumers) | 0 |
| Published | constant 1,000/s |
| Aggregated | 951 to 1,049 /s |
| Snapshot age max | 254 ms |
| Stale flags raised | none |
| RSS start to end | ui 96 to 138 MB, sim 138 to 197 MB, aggregator 103 to 130 MB, anomaly 108 MB flat |

RSS: inconclusive. The start reading was taken after other warm-up scenarios and each process stayed flat over a further 60s, so it is probably heap warm-up, not a leak, but not proven.

## 3. Backpressure and broker limits

| Scenario | Measured | Result |
|---|---|---|
| Slow anomaly consumer, 300s at 1k/s, burst x5 every 30s (contended) | anomaly queue grew ~1.1k/s to 332k at 300s; aggregator depth 0; aggregator p99 max 54ms (median 16); anomaly processing ~490/s while slow; broker memory 0.21 to 0.33 GB peak (watermark 9.8 GB), alarms empty at every sample; after turning slow off: <50 in 8s, 332k drained in <20s | PASS |
| Dead aggregator for 60s | `stale.agg` true 3s after stop; aggregator depth rose to 59.6k; after restart stale cleared in 2s, depth 0 in 3s (47k/s catch-up); post-restart p99 spike 61s (old backlog) back to ~20ms in ~8s | PASS |
| 100 concurrent SSE clients, 60s at 1k/s (contended) | 21.3 KB/s per client (4 snapshots/s of ~5.3 KB); ui CPU 5.5 to 8.5%; ui RSS 92 to 93 MB flat; snapshot age p50 2ms, p99 8ms, max 13ms (sampled on 10 of 100 clients) | PASS |
| SSE client that never reads, 60s at 5k/s (contended) | server closed the socket between 20s and 25s; ui RSS 108 to 135 MB (no growth) | PASS |

## 4. Fault injection and correctness (contended)

| Scenario | Measured | Result |
|---|---|---|
| kill -9 aggregator and anomaly at 1k/s for 15s, restart; 3 runs (run 1 invalid, see below) | 18,426 and 18,427 pings published; each of aggregator, anomaly, ui-feed acked all of them; 0 per-vehicle ts regressions, 0 duplicates on an audit queue; redeliveries after kill: aggregator 1-2, anomaly 0-40; depth 0 after drain. First pass (62,039 pings) the same: all acked once | PASS |
| kill -9 ui, then sim, restart | a new SSE client gets `full:true` with 1000 vehicles within 5s (first pass: ~1.2s) | PASS |
| Staleness flags | after 10s kill: `stale.agg` true in 2.6s, `stale.pub` 2.5s, `stale.anomaly` 2.8s; all false 1.8s after restart | PASS |
| Queue arguments | ping queues carry `x-max-length` 500000 and `x-overflow` drop-head (checked via the management API) | PASS |
| `PUT /api/control` fuzz, 24 variants | no crash; 400 for bad JSON/null/NaN/empty, 204 otherwise (ignored or clamped); 3 KB body gets the socket destroyed | PASS |
| Non-JSON garbage into ui-feed, aggregator, anomaly, out, control | every role stays alive, bad message logged and dropped | PASS (after fix 1) |
| Valid JSON of wrong shape (`null`, `{}`, `[1,2]`, fractional vehicle id, string rate) | first run: `ui` crash-looped, `sim` wedged at 0 pings. After fix 2: all six bad bodies to ping queues, results queue and control fanout, then `{"rate":"x"}`: no role died, sim still 1,000/s, no `fatal` in logs | PASS (after fix 2) |

## 5. Browser QA (real Chrome, real servers, port 4231)

| Check | Observed | Result |
|---|---|---|
| Page renders, health healthy, 1000 vehicles | published 1,000/s, processed 957 to 1,008/s, p99 15 to 30ms, UI lag 1 to 2ms; 996 of 1000 dots moved between two snapshots | PASS |
| Rate slider to 4,000 (real mouse click) | published 4,000/s, p99 30 to 49ms, slider stays | PASS |
| Burst | 1,000 then 4,999 to 5,000/s for 4 to 5s, then back; p99 max 52ms | PASS |
| Slow consumer | anomaly depth 658 to ~9.6k, "backlog growing", then healthy after off | PASS |
| Kill aggregator | page shows dashes for processed/p99/p50, health "aggregator not reporting", recovers ~1s after restart | PASS |
| Alerts | speeding (101 to 129 km/h) and stopped alerts with valid vehicle ids | PASS |
| Console | no errors (tracking began after page load) | PASS |
| 390px layout | single column, no horizontal overflow (tested in a 390px iframe: the window resize tool did not shrink the real window) | PASS (not a true viewport) |

## Bugs found and fixed

| # | Bug | Found by | Fix |
|---|---|---|---|
| 1 | A non-JSON message on the ui-feed queue crashed `ui`, redelivered on restart = crash loop; a bad control message killed `sim` and `anomaly` | fault pass 1 | try/catch + ack/drop in `ui.ts`, `shared.ts` |
| 2 | Valid-JSON wrong-shape data (`null`, `{}`, `[1,2]`) still killed `ui` (loop); a string `rate` made `sim` publish nothing forever with no UI warning | fault pass 2 | `isPing` / `isOutMsg` / `parseControl` in `logic.ts`, used by consumers, ui, control channel and `PUT /api/control`; 1 unit test |
| 3 | After a role died the UI kept showing its last p99/rate | backpressure pass 1 | per-kind `seen` times, `stale` flags after 3s; page shows a dash and "<role> not reporting" |
| 4 | Ping queues unbounded: a dead consumer could grow the shared broker without limit | backpressure pass 1 | `x-max-length` 500k per shard, drop-head |
| 5 | SSE writes ignored backpressure (a stalled reader buffers forever) | code review in pass 1 | drop clients with `writableNeedDrain`; EventSource reconnects with a full snapshot (verified with a never-reading client) |
| 6 | Rate slider could send a stale value if it lost focus within the 150ms debounce | browser QA | value captured at event time |
| 7 | Alert speeds shown as unrounded floats | browser QA | rounded |

Still open (minor): a body over 1 KB to `PUT /api/control` gets the socket destroyed instead of a 413; at 390px the canvas map scales down and its numbers are hard to read; while a role is stale the raw API still carries its last numbers (only the page honours `stale`).

## Not verified

- The 500k queue cap (drop-head) was never reached: slow consumption at ~1.1k/s needs ~7.5 min per shard queue to get there, the longest run was 5 min (332k).
- Raft WAL disk growth under a long backlog.
- Whether any ping was processed twice: acks equal publishes and redelivery happens after kill -9 (at-least-once), but the consumers' internal processing order is not externally observable (the aggregator keeps the latest ping per vehicle and guards with `prev.ts <= p.ts`).
- RSS leak over the 10-minute soak (see section 2).
- A true mobile viewport, and a long browser session.
- Max consumer/broker ceiling: the ramp is capped by a single simulator process.
- Each scenario was run once, and the contended runs share CPU with other tests.

#!/usr/bin/env -S pnpm exec tsx
// Chaos scenarios: sustained hold load on a fresh performance, one injected fault, then assertions on
// STATE (events.v1 = truth, Redis read model via the gateway, consumer lag), never on logs.
//   chaos.ts <writer-kill|kafka-restart|projector-outage> [rate=150] [seconds=15]
// Needs `./x up` (all services), docker, and the gateway's waiting-room gate OFF. Native services are
// killed by process group and brought back with `./x up --no-seed` (idempotent).
import { exec, execSync } from 'node:child_process';
import { promisify } from 'node:util';
import { DEV_PARTITION_COUNT, EVENTS_TOPIC, partitionForKey, replayPartitionToEnd, unpackEnvelope } from '@seatlock/messaging';
import { decodeEvent } from '@seatlock/seat-map-codec';

const BASE = process.env['BASE_URL'] ?? 'http://localhost:3000/api';
const brokers = process.env['KAFKA_BROKERS'] ?? 'localhost:19092';
const [scenario, rateArg, secArg] = process.argv.slice(2);
const RATE = Number(rateArg ?? 150);
const SECONDS = Number(secArg ?? 15);
const FAULT_AT_MS = 5_000;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const sh = (cmd: string) => execSync(cmd, { cwd: new URL('../../..', import.meta.url).pathname, encoding: 'utf8', shell: '/bin/bash', stdio: ['ignore', 'pipe', 'pipe'] });

function killPort(port: number): void {
  const pid = sh(`ss -ltnp "sport = :${port}" | rg -o 'pid=[0-9]+' | rg -o '[0-9]+' | head -1`).trim();
  if (!pid) throw new Error(`nothing listening on :${port}`);
  const pgid = sh(`ps -o pgid= -p ${pid}`).trim();
  sh(`kill -9 -- -${pgid}`);
}
const restartServices = () => sh('./x up --no-seed');

const faults: Record<string, { inject: () => Promise<void>; recover: () => Promise<void> }> = {
  'writer-kill': { inject: async () => killPort(3004), recover: async () => void restartServices() },
  // async on purpose: a sync exec would freeze this process's load loop for the whole outage
  'kafka-restart': { inject: async () => void (await promisify(exec)('docker restart seatlock-kafka-1')), recover: async () => undefined },
  // the projector stays down for the whole load, then comes back and must catch up from its committed offsets
  'projector-outage': { inject: async () => killPort(3002), recover: async () => void restartServices() },
};
const fault = scenario ? faults[scenario] : undefined;
if (!fault) {
  console.error(`usage: chaos.ts <${Object.keys(faults).join('|')}> [rate] [seconds]`);
  process.exit(2);
}

const performanceId = `chaos-${scenario}-${Date.now()}`;
const total = RATE * SECONDS + 10;
sh(`pnpm exec tsx tools/scripts/src/seed-performance.ts ${performanceId} 1 ${total}`);
await sleep(8_000); // seed applied + projected before the load

// --- load: one distinct seat per request, so an accepted request must become exactly one SeatsHeld
const accepted = new Set<string>();
const failed = new Set<string>();
const inFlight: Promise<void>[] = [];
let n = 0;
const t0 = Date.now();
let faultDone: Promise<void> | undefined;
while (Date.now() - t0 < SECONDS * 1000) {
  const tick = Date.now();
  for (let i = 0; i < Math.ceil(RATE / 10); i++) {
    const seat = `A-${++n}`;
    inFlight.push(
      fetch(`${BASE}/performances/${performanceId}/holds`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ seatIds: [seat] }),
        signal: AbortSignal.timeout(10_000),
      }).then(
        (res) => void (res.status === 202 ? accepted.add(seat) : failed.add(seat)),
        () => void failed.add(seat), // outcome unknown: the produce may or may not have landed
      ),
    );
  }
  if (!faultDone && Date.now() - t0 >= FAULT_AT_MS) {
    console.log(`t=${Math.round((Date.now() - t0) / 1000)}s injecting ${scenario}`);
    faultDone = fault.inject();
  }
  await sleep(Math.max(0, 100 - (Date.now() - tick)));
}
await Promise.all(inFlight);
await faultDone;
console.log(`load done: accepted=${accepted.size} failed/unknown=${failed.size}`);
await fault.recover();

// --- truth: events.v1 for this performance
async function events() {
  const held = new Map<string, number>(); // seatId -> SeatsHeld count
  let rejected = 0;
  await replayPartitionToEnd({
    brokers,
    topic: EVENTS_TOPIC,
    partition: partitionForKey(performanceId, DEV_PARTITION_COUNT),
    fromOffset: 0,
    onMessage: (m) => {
      if (!m.value) return;
      const e = decodeEvent(unpackEnvelope(m.value));
      if (!e || !('performanceId' in e) || e.performanceId !== performanceId) return;
      if (e.type === 'SeatsHeld') for (const s of e.seatIds) held.set(s, (held.get(s) ?? 0) + 1);
      if (e.type === 'SeatsHeldRejected') rejected++;
    },
  });
  return { held, rejected };
}
async function waitUntil(what: string, ms: number, fn: () => Promise<boolean>): Promise<boolean> {
  const end = Date.now() + ms;
  while (Date.now() < end) {
    try {
      if (await fn()) return true;
    } catch {
      /* service still coming back */
    }
    await sleep(2_000);
  }
  console.error(`TIMEOUT waiting for ${what}`);
  return false;
}

const result: Record<string, unknown> = { scenario, performanceId, accepted: accepted.size, unknown: failed.size };
const caughtUp = await waitUntil('every accepted hold to be a SeatsHeld (writer caught up)', 240_000, async () => {
  const { held } = await events();
  return [...accepted].every((s) => held.has(s));
});
const { held, rejected } = await events();
const doubleHeld = [...held].filter(([, c]) => c > 1).map(([s]) => s);
const lost = [...accepted].filter((s) => !held.has(s));
result['heldInLog'] = held.size;
result['rejected'] = rejected;
result['lostAccepted'] = lost.length;
result['doubleHeld'] = doubleHeld.length;
result['unknownThatLanded'] = [...failed].filter((s) => held.has(s)).length;

// --- read model converges: gateway seat map (Redis) shows exactly the held seats
const converged = await waitUntil('Redis read model to match events.v1', 240_000, async () => {
  const res = await fetch(`${BASE}/performances/${performanceId}/seatmap`, { signal: AbortSignal.timeout(5_000) });
  const body = (await res.json()) as { seats: { seatId: string; status: string }[] };
  const heldInRedis = new Set(body.seats.filter((s) => s.status === 'HELD').map((s) => s.seatId));
  return heldInRedis.size === held.size && [...held.keys()].every((s) => heldInRedis.has(s));
});
result['writerCaughtUp'] = caughtUp;
result['readModelConverged'] = converged;

const ok = caughtUp && converged && lost.length === 0 && doubleHeld.length === 0;
console.log(JSON.stringify(result));
console.log(ok ? `PASS ${scenario}` : `FAIL ${scenario}`);
process.exit(ok ? 0 : 1);

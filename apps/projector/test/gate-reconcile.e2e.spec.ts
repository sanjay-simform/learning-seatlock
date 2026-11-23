// Phase 8 end-to-end: offline gates, partition tolerance and order-independent reconciliation, on live infra.
// Spawns the REAL api-gateway (GATES_ENABLED, run-scoped scans topic via API_GATEWAY_SCANS_TOPIC) and the REAL projector
// (run-scoped gate group via PROJECTOR_GATE_GROUP_PURPOSE + PROJECTOR_SCANS_TOPIC; private events/saga/waiting-room topics
// so nothing replays shared history). Scanners are in-test libs/gate-scanner devices; orders are seeded straight into Redis
// (orders are not under test) and tickets come from the real GET /orders/:id/tickets. Assertions are on the gate-report
// route and the projector's Redis keys only. "Projection caught up" = run-scoped gate group lag 0 on the scans topic
// (EventConsumer commits after the handler), polled, never slept.

import { ChildProcess, spawn } from 'node:child_process';
import { generateKeyPairSync, randomBytes, randomUUID } from 'node:crypto';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import {
  consumerGroup,
  createRedisClient,
  createTopic,
  deleteConsumerGroup,
  deleteTopic,
  gateDuplicatesKey,
  gateEnteredKey,
  gateScansKey,
  gateTicketKey,
  getConsumerLag,
  orderRedisKey,
  orderRevokedRedisKey,
} from '@seatlock/messaging';
import { acked, applyManifest, createScanner, pendingBatch, scan, type Manifest, type OutboxEntry, type ScanOutcome, type Scanner } from '@seatlock/gate-scanner';

// Duplicated from independent-projections.integration.spec.ts on purpose (no shared test lib across specs yet).
const brokers = (): string => process.env['KAFKA_BROKERS'] ?? 'localhost:19092';
const RUN = (process.env['TEST_RUN_ID'] ?? `local-${randomUUID().slice(0, 8)}`).replace(/[^A-Za-z0-9_-]/g, '-').slice(0, 24);

const REPO_ROOT = path.resolve(fileURLToPath(new URL('.', import.meta.url)), '../../..');
const NX_BIN = path.join(REPO_ROOT, 'node_modules/.bin/nx');
const API = 'http://localhost:3000/api';
const PROJECTOR_HEALTH = 'http://localhost:3002/health';

const scansTopic = `seatlock.test.gate.scans.${RUN}`;
const privateTopics = ['events', 'saga', 'waiting-room'].map((k) => `seatlock.test.gate.${k}.${RUN}`);
const gatePurpose = `gate-redis-test-${RUN}`;
const wrPurpose = `waiting-room-redis-test-${RUN}`;
const gateGroup = consumerGroup('projector', gatePurpose);

const GATE_KEY = randomBytes(24).toString('hex');
const SIGNING_KEY = generateKeyPairSync('ed25519').privateKey.export({ type: 'pkcs8', format: 'pem' }).toString();
// Fixed scan clock shared by every performance, so reports of different performances compare exactly.
const T0 = Date.now() - 10 * 60_000;

const perf = (n: string): string => `gr-${RUN}-${n}`; // SAFE_ID: <= 64 chars, no ':'
const ALL_PERFS = ['p1', 'p2', 'p3', 'p4', 'p5', 'p6', 'p7', 'p8', 'p9'].map(perf);

interface GateReport {
  entered: number;
  duplicates: { ticketId: string; entryCount: number; first: { gateId: string; deviceSeq: number; scannedAtMs: number } }[];
  scannedAfterRevocation: string[];
  rejected: Record<'REJECTED_INVALID' | 'REJECTED_REVOKED' | 'REJECTED_DUPLICATE_LOCAL', number>;
  truncated: boolean;
}

function childEnv(overrides: Record<string, string>): NodeJS.ProcessEnv {
  // Strip NX_*: Nx refuses a nested `serve` as recursive task invocation (testing.md).
  const env = Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith('NX_')));
  return { ...env, KAFKA_BROKERS: brokers(), ...overrides };
}

// Last ~8KB of each spawned service's output, only for timeout error messages (never asserted on).
const outputTail = new Map<ChildProcess, string>();
const tailOf = (proc: ChildProcess | undefined): string => (proc ? (outputTail.get(proc) ?? '') : '');

function spawnServe(project: string, env: Record<string, string>): ChildProcess {
  const proc = spawn(NX_BIN, ['run', `${project}:serve`], { cwd: REPO_ROOT, stdio: ['ignore', 'pipe', 'pipe'], detached: true, env: childEnv(env) });
  outputTail.set(proc, '');
  const keep = (chunk: Buffer): void => {
    outputTail.set(proc, (tailOf(proc) + chunk.toString()).slice(-8_192));
  };
  proc.stdout?.on('data', keep);
  proc.stderr?.on('data', keep);
  return proc;
}

const spawnProjector = (): ChildProcess =>
  spawnServe('@seatlock/projector', {
    PORT: '3002',
    PROJECTOR_EVENTS_TOPIC: privateTopics[0] as string,
    PROJECTOR_SAGA_TOPIC: privateTopics[1] as string,
    PROJECTOR_WAITING_ROOM_TOPIC: privateTopics[2] as string,
    PROJECTOR_WAITING_ROOM_GROUP_PURPOSE: wrPurpose,
    PROJECTOR_SCANS_TOPIC: scansTopic,
    PROJECTOR_GATE_GROUP_PURPOSE: gatePurpose,
  });

const spawnGateway = (): ChildProcess =>
  spawnServe('@seatlock/api-gateway', {
    PORT: '3000',
    GATES_ENABLED: 'true',
    GATE_SYNC_KEY: GATE_KEY,
    TICKET_SIGNING_KEY: SIGNING_KEY,
    API_GATEWAY_SCANS_TOPIC: scansTopic,
  });

function killGroup(proc: ChildProcess | undefined, signal: NodeJS.Signals): Promise<void> {
  return new Promise((resolve) => {
    if (!proc || proc.exitCode !== null || !proc.pid) return resolve();
    proc.once('exit', () => resolve());
    try {
      process.kill(-proc.pid, signal); // whole group: nx serve runs the app in a nested worker
    } catch {
      resolve(); // already gone
    }
  });
}

async function waitFor(what: string, check: () => Promise<boolean>, timeoutMs = 60_000, context?: () => string): Promise<void> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (await check()) return;
    await new Promise((r) => setTimeout(r, 200));
  }
  throw new Error(`timed out waiting for ${what}${context ? `\n--- output tail ---\n${context()}` : ''}`);
}

const answers = async (url: string, headers: Record<string, string> = {}): Promise<boolean> => {
  try {
    return (await fetch(url, { headers })).ok;
  } catch {
    return false;
  }
};

async function api(method: 'GET' | 'POST', p: string, body?: unknown): Promise<{ status: number; json: unknown }> {
  const res = await fetch(`${API}${p}`, {
    method,
    headers: { 'x-gate-key': GATE_KEY, ...(body === undefined ? {} : { 'content-type': 'application/json' }) },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  return { status: res.status, json: (await res.json()) as unknown };
}

async function apiOk<T>(method: 'GET' | 'POST', p: string, body?: unknown): Promise<T> {
  const { status, json } = await api(method, p, body);
  if (status < 200 || status >= 300) throw new Error(`${method} ${p} -> ${status} ${JSON.stringify(json)}`);
  return json as T;
}

const report = (pid: string): Promise<GateReport> => apiOk<GateReport>('GET', `/performances/${pid}/gate-report`);
const manifest = (pid: string): Promise<Manifest> => apiOk<Manifest>('GET', `/performances/${pid}/gate-manifest`);

// Every scan the gateway accepted (202) in this run: each is one record on the run-scoped scans topic.
let produced = 0;

/** Caught up = lag 0 AND the group's committed offsets cover every record this run produced. The second condition
 *  keeps a group that has not been assigned yet (no commits) from passing on a stale/zero end-offset read. */
async function drained(): Promise<void> {
  await waitFor(`gate projection to commit ${produced} records`, async () => {
    const lag = await getConsumerLag({ brokers: brokers(), groupId: gateGroup, topic: scansTopic });
    return lag.total === 0 && lag.partitions.reduce((sum, p) => sum + p.committedOffset, 0) >= produced;
  });
}

type WireScan = Pick<OutboxEntry, 'deviceSeq' | 'scannedAtMs' | 'outcome' | 'ticketId'>;
const wire = (batch: readonly OutboxEntry[]): WireScan[] => batch.map(({ deviceSeq, scannedAtMs, outcome, ticketId }) => ({ deviceSeq, scannedAtMs, outcome, ticketId }));

async function postSync(gateId: string, pid: string, scans: readonly WireScan[]): Promise<Manifest> {
  const res = await apiOk<{ accepted: number; manifest: Manifest }>('POST', `/gates/${gateId}/sync`, { performanceId: pid, scans });
  expect(res.accepted).toBe(scans.length);
  produced += res.accepted;
  return res.manifest;
}

// Same loop as tools/scripts/src/gate-sim.ts (apps may not import tools): batches of <= 500, ack only after a 2xx, apply the manifest.
async function syncGate(s: Scanner, pid: string): Promise<Scanner> {
  let cur = s;
  while (cur.outbox.length > 0) {
    const batch = pendingBatch(cur, 500);
    const m = await postSync(cur.gateId, pid, wire(batch));
    cur = applyManifest(acked(cur, batch[batch.length - 1]?.deviceSeq ?? 0), m);
  }
  await drained();
  return cur;
}

function scanAll(s: Scanner, pid: string, scans: readonly [credential: string, atMs: number][]): [Scanner, ScanOutcome[]] {
  let cur = s;
  const outcomes: ScanOutcome[] = [];
  for (const [credential, atMs] of scans) {
    let outcome: ScanOutcome;
    [cur, outcome] = scan(cur, credential, pid, atMs);
    outcomes.push(outcome);
  }
  return [cur, outcomes];
}

describe('gate reconciliation e2e (offline gates, live gateway + projector)', () => {
  const redis = createRedisClient();
  const orderIds: string[] = [];
  let projector: ChildProcess | undefined;
  let gateway: ChildProcess | undefined;
  let publicKeyPem = '';

  async function seedOrder(pid: string, orderId: string, seatIds: string[]): Promise<Map<string, string>> {
    orderIds.push(orderId);
    await redis.hset(orderRedisKey(orderId), { status: 'CONFIRMED', performanceId: pid, seatIds: JSON.stringify(seatIds) });
    const { tickets } = await apiOk<{ tickets: { seatId: string; ticketId: string; credential: string }[] }>('GET', `/orders/${orderId}/tickets`);
    expect(tickets.map((t) => t.ticketId)).toEqual(seatIds.map((seat) => `${orderId}:${seat}`));
    return new Map(tickets.map((t) => [t.seatId, t.credential]));
  }

  async function gateScanner(gateId: string, pid: string): Promise<Scanner> {
    return applyManifest(createScanner({ gateId, publicKeyPem }), await manifest(pid));
  }

  /** Every projector key of a performance, materialised (hashes and sets), for exact before/after comparison. */
  async function dumpGateKeys(pid: string): Promise<Record<string, unknown>> {
    const keys = (await redis.keys(`gate:${pid}:*`)).sort();
    const out: Record<string, unknown> = {};
    for (const k of keys) out[k] = (await redis.type(k)) === 'set' ? (await redis.smembers(k)).sort() : await redis.hgetall(k);
    return out;
  }

  beforeAll(async () => {
    if ((await answers(PROJECTOR_HEALTH)) || (await answers(`${API}/performances`))) {
      throw new Error('ports 3000/3002 must be free: a stale gateway/projector would corrupt this run');
    }
    await createTopic(brokers(), scansTopic, 6); // gateway produces with partitionForKey(key, 6)
    for (const t of privateTopics) await createTopic(brokers(), t, 1);
    // Sequential: two concurrent `nx serve` builds would race on shared lib outputs.
    projector = spawnProjector();
    await waitFor('projector health', () => answers(PROJECTOR_HEALTH), 180_000, () => tailOf(projector));
    gateway = spawnGateway();
    await waitFor('gateway gate routes', () => answers(`${API}/gates/public-key`, { 'x-gate-key': GATE_KEY }), 180_000, () => tailOf(gateway));
    ({ publicKeyPem } = await apiOk<{ publicKeyPem: string }>('GET', '/gates/public-key'));
  }, 400_000);

  afterAll(async () => {
    // SIGTERM: both leave their groups cleanly, so the run-scoped groups are deletable at once.
    await Promise.all([killGroup(gateway, 'SIGTERM'), killGroup(projector, 'SIGTERM')]);
    const keys = [
      ...orderIds.map(orderRedisKey),
      ...ALL_PERFS.map(orderRevokedRedisKey),
      ...(await Promise.all(ALL_PERFS.map((pid) => redis.keys(`gate:${pid}:*`)))).flat(),
    ];
    if (keys.length > 0) await redis.del(...keys);
    redis.disconnect();
    await deleteConsumerGroup(brokers(), gateGroup);
    await deleteConsumerGroup(brokers(), consumerGroup('projector', wrPurpose));
    for (const t of [scansTopic, ...privateTopics]) await deleteTopic(brokers(), t);
  }, 90_000);

  /** Scenario 1 body: gates A and B partitioned, both admit the shared ticket, then reconnect in `syncOrder`. */
  async function partitionRun(pid: string, syncOrder: readonly ['A', 'B'] | readonly ['B', 'A']): Promise<GateReport> {
    const orderId = `${pid}-o1`;
    const seats = Array.from({ length: 41 }, (_, i) => `S${String(i).padStart(2, '0')}`); // S00 shared, S01-S20 A, S21-S40 B
    const cred = await seedOrder(pid, orderId, seats);
    const c = (seat: string): string => cred.get(seat) as string;

    const gates: Record<'A' | 'B', Scanner> = { A: await gateScanner('A', pid), B: await gateScanner('B', pid) };
    // Offline from here: no network until the syncs below.
    let outA: ScanOutcome[];
    let outB: ScanOutcome[];
    [gates.A, outA] = scanAll(gates.A, pid, [
      [c('S00'), T0 + 1_000],
      ...seats.slice(1, 21).map((s, i): [string, number] => [c(s), T0 + 2_000 + i]),
      [c('S00'), T0 + 3_000], // edge dedup: local duplicate, never an entry
      [c('S01'), T0 + 3_001],
    ]);
    [gates.B, outB] = scanAll(gates.B, pid, [
      [c('S00'), T0 + 1_500], // the same ticket, admitted again: B cannot know A did
      ...seats.slice(21).map((s, i): [string, number] => [c(s), T0 + 2_500 + i]),
      [c('S21'), T0 + 3_500],
    ]);
    expect(outA).toEqual([...Array<ScanOutcome>(21).fill('ACCEPTED'), 'REJECTED_DUPLICATE_LOCAL', 'REJECTED_DUPLICATE_LOCAL']);
    expect(outB).toEqual([...Array<ScanOutcome>(21).fill('ACCEPTED'), 'REJECTED_DUPLICATE_LOCAL']);

    const [first, second] = syncOrder;
    gates[first] = await syncGate(gates[first], pid);
    const partial = await report(pid);
    expect(partial.entered).toBe(21);
    expect(partial.duplicates).toEqual([]);
    gates[second] = await syncGate(gates[second], pid);
    expect(gates.A.outbox).toEqual([]);
    expect(gates.B.outbox).toEqual([]);

    const shared = `${orderId}:S00`;
    const r = await report(pid);
    expect(r).toEqual({
      entered: 41,
      duplicates: [{ ticketId: shared, entryCount: 2, first: { gateId: 'A', deviceSeq: 1, scannedAtMs: T0 + 1_000 } }],
      scannedAfterRevocation: [],
      rejected: { REJECTED_INVALID: 0, REJECTED_REVOKED: 0, REJECTED_DUPLICATE_LOCAL: 3 },
      truncated: false,
    });
    expect(await redis.scard(gateEnteredKey(pid))).toBe(41);
    expect(await redis.smembers(gateDuplicatesKey(pid))).toEqual([shared]);
    expect(await redis.hgetall(gateTicketKey(pid, shared))).toEqual({ 'A#1': String(T0 + 1_000), 'B#1': String(T0 + 1_500) });
    expect(await redis.hlen(gateScansKey(pid))).toBe(23 + 22);
    return r;
  }

  const normalise = (r: GateReport, pid: string): unknown => JSON.parse(JSON.stringify(r).replaceAll(pid, 'PERF'));

  it('1. partition: two offline gates admit the same ticket; A-then-B and B-then-A reconcile to the same report', async () => {
    const ab = await partitionRun(perf('p1'), ['A', 'B']);
    const ba = await partitionRun(perf('p2'), ['B', 'A']);
    expect(normalise(ba, perf('p2'))).toEqual(normalise(ab, perf('p1')));
  }, 120_000);

  it('2. revocation: a stale gate admits a refunded ticket (reported); a gate synced after the revoke refuses it', async () => {
    const pid = perf('p3');
    const revokedOrder = `${pid}-o1`;
    const keptOrder = `${pid}-o2`;
    const r1 = (await seedOrder(pid, revokedOrder, ['R1'])).get('R1') as string;
    const kept = await seedOrder(pid, keptOrder, ['K1', 'K2']);

    let stale = await gateScanner('C', pid); // manifest fetched before the refund
    let fresh = await gateScanner('D', pid);
    await redis.sadd(orderRevokedRedisKey(pid), revokedOrder); // the order is refunded
    expect((await api('GET', `/orders/${revokedOrder}/tickets`)).status).toBe(409);

    let outcomes: ScanOutcome[];
    [stale, outcomes] = scanAll(stale, pid, [[r1, T0 + 1_000], [kept.get('K1') as string, T0 + 1_001]]);
    expect(outcomes).toEqual(['ACCEPTED', 'ACCEPTED']); // offline: the gate cannot know yet
    stale = await syncGate(stale, pid);
    expect(stale.revoked.has(`${revokedOrder}:R1`)).toBe(true);

    [fresh, outcomes] = scanAll(fresh, pid, [[kept.get('K2') as string, T0 + 2_000]]);
    fresh = await syncGate(fresh, pid); // syncs AFTER the revoke: receives it in the manifest
    [fresh, outcomes] = scanAll(fresh, pid, [[r1, T0 + 2_001]]);
    expect(outcomes).toEqual(['REJECTED_REVOKED']);
    fresh = await syncGate(fresh, pid);

    expect(await report(pid)).toEqual({
      entered: 3,
      duplicates: [],
      scannedAfterRevocation: [`${revokedOrder}:R1`],
      rejected: { REJECTED_INVALID: 0, REJECTED_REVOKED: 1, REJECTED_DUPLICATE_LOCAL: 0 },
      truncated: false,
    });
    expect((await redis.smembers(gateEnteredKey(pid))).sort()).toEqual([`${revokedOrder}:R1`, `${keptOrder}:K1`, `${keptOrder}:K2`]);
  }, 120_000);

  it('4. lost ack: resending the same batch leaves the projection unchanged', async () => {
    const pid = perf('p4');
    const cred = await seedOrder(pid, `${pid}-o1`, ['L1', 'L2', 'L3']);
    let gate = await gateScanner('E', pid);
    [gate] = scanAll(gate, pid, [['L1', T0 + 1], ['L2', T0 + 2], ['L1', T0 + 3], ['L3', T0 + 4]].map(([s, t]): [string, number] => [cred.get(s as string) as string, t as number]));
    const batch = pendingBatch(gate, 500);

    // First delivery lands, but its 202 is "lost": the device does not ack and resends the identical batch.
    await postSync('E', pid, wire(batch));
    await drained();
    const once = await report(pid);
    const keysOnce = await dumpGateKeys(pid);
    await postSync('E', pid, wire(batch));
    await drained();
    gate = acked(gate, batch[batch.length - 1]?.deviceSeq ?? 0);
    expect(gate.outbox).toEqual([]);

    expect(once).toEqual({
      entered: 3,
      duplicates: [],
      scannedAfterRevocation: [],
      rejected: { REJECTED_INVALID: 0, REJECTED_REVOKED: 0, REJECTED_DUPLICATE_LOCAL: 1 },
      truncated: false,
    });
    expect(await report(pid)).toEqual(once);
    expect(await dumpGateKeys(pid)).toEqual(keysOnce);
  }, 120_000);

  it('5. invalid credential: a tampered credential is rejected offline, reported, and never an entry', async () => {
    const pid = perf('p5');
    const good = (await seedOrder(pid, `${pid}-o1`, ['V1'])).get('V1') as string;
    const [head, payload, sig] = good.split('.') as [string, string, string];
    const tampered = `${head}.${payload}.${sig[0] === 'A' ? 'B' : 'A'}${sig.slice(1)}`; // first sig char: always changes a byte

    const [gate, outcomes] = scanAll(await gateScanner('F', pid), pid, [[tampered, T0 + 1], [good, T0 + 2]]);
    expect(outcomes).toEqual(['REJECTED_INVALID', 'ACCEPTED']);
    expect(gate.outbox[0]?.ticketId).toBe('');
    await syncGate(gate, pid);

    expect(await report(pid)).toEqual({
      entered: 1,
      duplicates: [],
      scannedAfterRevocation: [],
      rejected: { REJECTED_INVALID: 1, REJECTED_REVOKED: 0, REJECTED_DUPLICATE_LOCAL: 0 },
      truncated: false,
    });
    expect(await redis.smembers(gateEnteredKey(pid))).toEqual([`${pid}-o1:V1`]);
    expect(await redis.hgetall(gateScansKey(pid))).toEqual({ 'F#1': 'REJECTED_INVALID', 'F#2': 'ACCEPTED' });
  }, 120_000);

  // Same scannedAtMs at two gates: `first` is the smaller (gateId, deviceSeq) whatever the arrival order. A's entry has the
  // HIGHER deviceSeq (2 vs 1), so a tie-break on deviceSeq before gateId, or first-arrival-wins, fails one of the two orders.
  async function tieRun(pid: string, syncOrder: readonly ['A', 'B'] | readonly ['B', 'A']): Promise<GateReport> {
    const orderId = `${pid}-o1`;
    const cred = await seedOrder(pid, orderId, ['X0', 'X1']);
    const gates: Record<'A' | 'B', Scanner> = {
      A: scanAll(await gateScanner('A', pid), pid, [[cred.get('X0') as string, T0 + 500], [cred.get('X1') as string, T0 + 1_000]])[0],
      B: scanAll(await gateScanner('B', pid), pid, [[cred.get('X1') as string, T0 + 1_000]])[0],
    };
    for (const g of syncOrder) gates[g] = await syncGate(gates[g], pid);
    const r = await report(pid);
    expect(r.duplicates).toEqual([{ ticketId: `${orderId}:X1`, entryCount: 2, first: { gateId: 'A', deviceSeq: 2, scannedAtMs: T0 + 1_000 } }]);
    expect(r.entered).toBe(2);
    return r;
  }

  it('6. tie-break: identical scannedAtMs -> first = smaller (gateId, deviceSeq) in both sync orders', async () => {
    const ab = await tieRun(perf('p6'), ['A', 'B']);
    const ba = await tieRun(perf('p7'), ['B', 'A']);
    expect(normalise(ba, perf('p7'))).toEqual(normalise(ab, perf('p6')));
  }, 120_000);

  // One identity (G#1) delivered with two different scannedAtMs: the stored entry keeps the MIN in both arrival orders.
  // H#1 at T0+4500 sits between the two copies, so last-write-wins would flip `first` to H in one of the orders.
  // The doctored copy is a hand-built batch POSTed to the real gateway (devices never do this; a buggy/replayed device could).
  async function minMergeRun(pid: string, laterFirst: boolean): Promise<GateReport> {
    const orderId = `${pid}-o1`;
    const ticketId = `${orderId}:Y1`;
    const y1 = (await seedOrder(pid, orderId, ['Y1'])).get('Y1') as string;
    const later = scanAll(await gateScanner('G', pid), pid, [[y1, T0 + 5_000]])[0];
    const g1 = later.outbox[0] as OutboxEntry;
    const earlierCopy: WireScan = { deviceSeq: g1.deviceSeq, scannedAtMs: T0 + 4_000, outcome: g1.outcome, ticketId: g1.ticketId };
    if (laterFirst) {
      await syncGate(later, pid);
      await postSync('G', pid, [earlierCopy]);
    } else {
      await postSync('G', pid, [earlierCopy]);
      await syncGate(later, pid);
    }
    await syncGate(scanAll(await gateScanner('H', pid), pid, [[y1, T0 + 4_500]])[0], pid); // drains

    expect(await redis.hgetall(gateTicketKey(pid, ticketId))).toEqual({ 'G#1': String(T0 + 4_000), 'H#1': String(T0 + 4_500) });
    expect(await redis.hgetall(gateScansKey(pid))).toEqual({ 'G#1': 'ACCEPTED', 'H#1': 'ACCEPTED' });
    const r = await report(pid);
    expect(r.duplicates).toEqual([{ ticketId, entryCount: 2, first: { gateId: 'G', deviceSeq: 1, scannedAtMs: T0 + 4_000 } }]);
    return r;
  }

  it('7. min-merge: a conflicting re-delivery of one (gateId, deviceSeq) keeps the min scannedAtMs in both orders', async () => {
    const laterFirst = await minMergeRun(perf('p8'), true);
    const earlierFirst = await minMergeRun(perf('p9'), false);
    expect(normalise(earlierFirst, perf('p9'))).toEqual(normalise(laterFirst, perf('p8')));
  }, 120_000);

  it('3. rebuild from zero: projection dropped + group reset -> identical reports and keys', async () => {
    const before = await Promise.all(ALL_PERFS.map(async (pid) => ({ report: await report(pid), keys: await dumpGateKeys(pid) })));
    expect(before.every((b) => b.report.entered > 0)).toBe(true);

    await killGroup(projector, 'SIGKILL'); // ungraceful: the group lingers until its session times out
    const keys = (await Promise.all(ALL_PERFS.map((pid) => redis.keys(`gate:${pid}:*`)))).flat();
    await redis.del(...keys);
    expect((await report(perf('p1'))).entered).toBe(0);
    await deleteConsumerGroup(brokers(), gateGroup); // retries through "group is not empty"

    projector = spawnProjector();
    await waitFor('projector health', () => answers(PROJECTOR_HEALTH), 180_000, () => tailOf(projector));
    await drained();
    await waitFor('rebuilt reports to match', async () => {
      const reports = await Promise.all(ALL_PERFS.map(report));
      return JSON.stringify(reports) === JSON.stringify(before.map((b) => b.report));
    });
    const after = await Promise.all(ALL_PERFS.map(async (pid) => ({ report: await report(pid), keys: await dumpGateKeys(pid) })));
    expect(after).toEqual(before);
  }, 300_000);
});

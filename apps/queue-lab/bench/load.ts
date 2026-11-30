/**
 * Load test: spawns REAL processes (2 servers, N workers, 4 socket loadgens) against the dev Redis
 * and measures (A) BullMQ throughput vs worker count, (B) Redis Stream consumer-group drain rate,
 * (C) Socket.io fan-out across 2 servers via the Redis adapter.
 * Run: pnpm exec tsx bench/load.ts [queue|stream|socket|all]   (from apps/queue-lab; needs Redis)
 */
import { ChildProcess, fork, spawn } from 'node:child_process';
import { Queue, QueueEvents } from 'bullmq';
import { INSTANCES_KEY, newRedis, PREFIX, QUEUE, STREAM, GROUP, publish, Heartbeat } from '../src/shared';

const redis = newRedis();
const procs: ChildProcess[] = [];
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const URLS = ['http://localhost:4011', 'http://localhost:4012'];

function start(file: string, env: Record<string, string>): ChildProcess {
  const p = spawn(process.execPath, ['--import', 'tsx', file], { env: { ...process.env, ...env }, stdio: 'ignore', detached: true });
  procs.push(p);
  return p;
}
const stop = (p: ChildProcess) => {
  try {
    process.kill(-(p.pid as number), 'SIGTERM');
  } catch {
    /* already gone */
  }
};
async function until(cond: () => Promise<boolean>, ms: number, what: string) {
  const end = Date.now() + ms;
  while (Date.now() < end) {
    if (await cond()) return;
    await sleep(100);
  }
  throw new Error(`timeout: ${what}`);
}
async function beats(kind: string): Promise<Heartbeat[]> {
  return Object.values(await redis.hgetall(INSTANCES_KEY))
    .map((r) => JSON.parse(r) as Heartbeat)
    .filter((h) => h.kind === kind && Date.now() - h.ts < 3500);
}
async function startServers(): Promise<ChildProcess[]> {
  const s = [4011, 4012].map((port) => start('src/main-server.ts', { PORT: String(port), INSTANCE_ID: `bench-${port}` }));
  await until(async () => (await beats('server')).filter((b) => String(b.id).startsWith('bench-')).length === 2, 30_000, 'servers up');
  return s;
}
const pct = (a: number[], p: number) => (a.length ? [...a].sort((x, y) => x - y)[Math.min(a.length - 1, Math.floor((a.length * p) / 100))] ?? 0 : 0);
const fmt = (n: number) => Math.round(n).toLocaleString('en-US');
async function wipe() {
  let c = '0';
  do {
    const [nc, k] = await redis.scan(c, 'MATCH', 'lab:*', 'COUNT', 1000);
    c = nc;
    if (k.length) await redis.del(...k);
  } while (c !== '0');
}

// ---------- A: BullMQ throughput vs workers ----------
async function queueBench(workers: number, concurrency: number, total: number) {
  await wipe();
  const servers = await startServers();
  const ws = Array.from({ length: workers }, (_, i) => start('src/main-worker.ts', { WORKER_ID: `bw-${i}`, CONCURRENCY: String(concurrency) }));
  await until(async () => (await beats('worker')).length >= workers, 30_000, 'workers up');
  const processed = async () => (await beats('worker')).reduce((a, b) => a + (b.processed ?? 0), 0);

  const t0 = Date.now();
  let left = total;
  const batch = async () => {
    while (left > 0) {
      const n = Math.min(1000, left);
      left -= n;
      const r = await fetch(`${URLS[0]}/api/jobs`, { method: 'POST', body: JSON.stringify({ count: n, failRate: 0, durationMs: 10 }) });
      if (r.status !== 202) throw new Error(`enqueue ${r.status}`);
    }
  };
  await Promise.all([batch(), batch(), batch(), batch()]);
  const tEnq = Date.now() - t0;
  const samples: Array<[number, number]> = [];
  await until(async () => {
    const p = await processed();
    samples.push([Date.now(), p]);
    return p >= total;
  }, 300_000, 'drain');
  const at = (frac: number) => samples.find(([, p]) => p >= total * frac) as [number, number];
  const [ta, pa] = at(0.2);
  const [tb, pb] = at(0.8);
  const steady = ((pb - pa) / (tb - ta)) * 1000;
  const overall = (total / (Date.now() - t0)) * 1000;
  console.log(
    `A workers=${workers} conc=${concurrency} jobs=${fmt(total)} | enqueue ${fmt((total / tEnq) * 1000)} jobs/s | process steady ${fmt(steady)} jobs/s (~${fmt(steady * 8)} events/s: 7 BullMQ + 1 stream) | end-to-end ${fmt(overall)} jobs/s`,
  );
  [...ws, ...servers].forEach(stop);
  await sleep(1500);
}

// ---------- B: stream consumer-group drain ----------
async function streamBench(total: number) {
  await wipe();
  const servers = await startServers();
  await sleep(1500); // group created by servers at start
  const t0 = Date.now();
  for (let i = 0; i < total; i += 1000) {
    const pipe = redis.pipeline();
    for (let j = 0; j < 1000; j++) pipe.xadd(STREAM, 'MAXLEN', '~', 100_000, '*', 'type', 'completed', 'jobId', String(i + j), 'worker', 'bench');
    await pipe.exec();
  }
  const tAdd = Date.now() - t0;
  const t1 = Date.now();
  await until(async () => {
    const g = (await redis.xinfo('GROUPS', STREAM)) as Array<unknown[]>;
    const row = Object.fromEntries(chunk(g[0] ?? []));
    return (row['lag'] === 0 || row['lag'] === null) && row['pending'] === 0;
  }, 120_000, 'group drained');
  const tDrain = Date.now() - t1;
  console.log(`B entries=${fmt(total)} | XADD (pipelined) ${fmt((total / tAdd) * 1000)}/s | group consume+ack by 2 servers ${fmt((total / (tAdd + tDrain)) * 1000)}/s end-to-end (drain after last add ${tDrain} ms)`);
  void publish;
  void GROUP;
  servers.forEach(stop);
  await sleep(1000);
}
const chunk = (a: unknown[]): Array<[string, unknown]> => {
  const o: Array<[string, unknown]> = [];
  for (let i = 0; i + 1 < a.length; i += 2) o.push([String(a[i]), a[i + 1]]);
  return o;
};


// ---------- STRESS: queue with failures, optional worker SIGKILL (exactness check) ----------
async function stressQueue(o: { workers: number; conc: number; total: number; failRate: number; durationMs: number; killWorkers?: number; label: string }) {
  await wipe();
  const servers = await startServers();
  const ws = Array.from({ length: o.workers }, (_, i) => start('src/main-worker.ts', { WORKER_ID: `sw-${i}`, CONCURRENCY: String(o.conc) }));
  await until(async () => (await beats('worker')).length >= o.workers, 30_000, 'workers up');
  const ev = new QueueEvents(QUEUE, { connection: newRedis(), prefix: PREFIX });
  await ev.waitUntilReady();
  const done = new Set<string>();
  const failed = new Set<string>();
  let dupes = 0;
  let stalled = 0;
  const seen = (id: string, into: Set<string>) => {
    if (done.has(id) || failed.has(id)) dupes++;
    into.add(id);
  };
  ev.on('completed', ({ jobId }) => seen(jobId, done));
  ev.on('failed', ({ jobId }) => seen(jobId, failed)); // 'failed' = final failure only
  ev.on('stalled', () => stalled++);

  const t0 = Date.now();
  let left = o.total;
  const flood = async () => {
    while (left > 0) {
      const n = Math.min(1000, left);
      left -= n;
      const r = await fetch(`${URLS[0]}/api/jobs`, { method: 'POST', body: JSON.stringify({ count: n, failRate: o.failRate, durationMs: o.durationMs }) });
      if (r.status !== 202) throw new Error(`enqueue ${r.status}`);
    }
  };
  await Promise.all([flood(), flood(), flood(), flood()]);
  const q = new Queue(QUEUE, { connection: newRedis(), prefix: PREFIX });
  const attempts = async () => (await beats('worker')).reduce((a, b) => a + (b.processed ?? 0), 0);
  let killedAt = 0;
  let timedOut = false;
  try {
    await until(async () => {
      if (o.killWorkers && !killedAt && done.size + failed.size >= o.total * 0.3) {
        ws.slice(0, o.killWorkers).forEach((w) => process.kill(-(w.pid as number), 'SIGKILL')); // hard crash, no graceful close
        killedAt = Date.now();
      }
      const c = await q.getJobCounts('waiting', 'active', 'delayed', 'prioritized');
      return done.size + failed.size >= o.total || (Object.values(c).every((v) => v === 0) && (await attempts()) > 0);
    }, 280_000, 'all jobs reach a final state');
  } catch {
    timedOut = true;
  }
  const secs = (Date.now() - t0) / 1000;
  await sleep(1500); // heartbeat carries the last counters
  const left2 = await q.getJobCounts('waiting', 'active', 'delayed');
  const att = await attempts();
  const final = done.size + failed.size;
  console.log(
    `S ${o.label}: workers=${o.workers} conc=${o.conc} jobs=${fmt(o.total)} failRate=${o.failRate} | ${secs.toFixed(1)}s ${fmt(final / secs)} jobs/s | completed ${fmt(done.size)} failed(final) ${fmt(failed.size)} (${((failed.size / o.total) * 100).toFixed(1)}%, expected ~${(o.failRate ** 3 * 100).toFixed(1)}%) | events-seen finals ${fmt(final)} (BullMQ events stream is capped: can undercount under flood) | still in queue ${JSON.stringify(left2)} | worker attempts ${fmt(att)} | duplicate finals ${dupes} | stalled events ${stalled}${killedAt ? ` | killed ${o.killWorkers} workers at ${((killedAt - t0) / 1000).toFixed(1)}s` : ''}${timedOut ? ' | TIMED OUT' : ''}`,
  );
  void Promise.race([Promise.all([ev.close(), q.close()]), sleep(3000)]);
  [...ws, ...servers].forEach(stop);
  await sleep(1500);
}

// ---------- STRESS: SIGKILL a stream consumer mid-drain (XAUTOCLAIM must recover its pending entries) ----------
async function streamKill(total: number) {
  await wipe();
  const servers = await startServers();
  await sleep(1500);
  for (let i = 0; i < total; i += 1000) {
    const pipe = redis.pipeline();
    for (let j = 0; j < 1000; j++) pipe.xadd(STREAM, 'MAXLEN', '~', 100_000, '*', 'type', 'completed', 'jobId', String(i + j), 'worker', 'bench');
    await pipe.exec();
    if (i === 3000) process.kill(-(servers[0]?.pid as number), 'SIGKILL'); // dies while entries are delivered but un-acked
  }
  const t0 = Date.now();
  let maxPending = 0;
  let row: Record<string, unknown> = {};
  await until(async () => {
    row = Object.fromEntries(chunk(((await redis.xinfo('GROUPS', STREAM)) as Array<unknown[]>)[0] ?? []));
    maxPending = Math.max(maxPending, Number(row['pending']));
    return (row['lag'] === 0 || row['lag'] === null) && row['pending'] === 0;
  }, 120_000, 'group fully acked');
  const consumers = (await redis.xinfo('CONSUMERS', STREAM, GROUP)) as Array<unknown[]>;
  console.log(
    `S stream-kill: ${fmt(total)} entries, server A SIGKILLed mid-delivery | all acked after ${((Date.now() - t0) / 1000).toFixed(1)}s more | pending (unacked) max seen ${maxPending}, final ${row['pending']}, lag ${row['lag']} | consumers ${consumers.map((c) => { const o = Object.fromEntries(chunk(c)); return `${o['name']}:pending=${o['pending']}`; }).join(' ')}`,
  );
  servers.forEach(stop);
  await sleep(1000);
}

// ---------- C: socket.io fan-out across 2 servers ----------
function ask<T>(c: ChildProcess, msg: object, ev: string): Promise<T> {
  return new Promise((res) => {
    const h = (m: { ev: string }) => {
      if (m.ev === ev) (c.off('message', h), res(m as T));
    };
    c.on('message', h);
    c.send(msg);
  });
}
async function socketBench(totalClients: number, rates: number[], secs: number) {
  await wipe();
  const servers = await startServers();
  const kids = Array.from({ length: 4 }, () => fork('bench/sock-client.ts', [], { execArgv: ['--import', 'tsx'] }));
  const per = Math.ceil(totalClients / 4);
  const conn = await Promise.all(kids.map((k) => ask<{ ok: number; failed: number }>(k, { cmd: 'connect', urls: URLS, n: per, sampleEvery: 50 }, 'connected')));
  const ok = conn.reduce((a, c) => a + c.ok, 0);
  const bad = conn.reduce((a, c) => a + c.failed, 0);
  await sleep(2500); // let adapter subscriptions and heartbeats settle
  const hb = (await beats('server')).filter((b) => String(b.id).startsWith('bench-'));
  console.log(`C clients connected ${fmt(ok)}/${fmt(totalClients)} (failed ${bad}); per server: ${hb.map((h) => `${h.id}=${h.clients}`).join(' ')}`);
  for (const rate of rates) {
    for (const k of kids) await ask(k, { cmd: 'report' }, 'report'); // zero counters
    const [sent] = await Promise.all([ask<{ sent: number }>(kids[0] as ChildProcess, { cmd: 'send', rate, ms: secs * 1000 }, 'sent')]);
    await sleep(2000); // let in-flight deliveries land
    const reps = await Promise.all(kids.map((k) => ask<{ deliveries: number; lat: number[] }>(k, { cmd: 'report' }, 'report')));
    const got = reps.reduce((a, r) => a + r.deliveries, 0);
    const expect = sent.sent * ok;
    const lat = reps.flatMap((r) => r.lat);
    console.log(
      `C ${fmt(rate)} msg/s x ${secs}s -> sent ${fmt(sent.sent)}, deliveries ${fmt(got)}/${fmt(expect)} (${((got / expect) * 100).toFixed(2)}%), ${fmt(got / secs)} deliveries/s | latency p50 ${pct(lat, 50)} p95 ${pct(lat, 95)} p99 ${pct(lat, 99)} max ${pct(lat, 100)} ms`,
    );
  }
  kids.forEach((k) => k.send({ cmd: 'exit' }));
  servers.forEach(stop);
  await sleep(1500);
}

(async () => {
  const which = process.argv[2] ?? 'all';
  try {
    if (which === 'queue' || which === 'all') for (const w of [1, 2, 4]) await queueBench(w, 50, 30_000);
    if (which === 'stream' || which === 'all') await streamBench(50_000);
    if (which === 'socket' || which === 'all') {
      await socketBench(400, [100, 300, 600, 1000], 5);
      await socketBench(2000, [50, 100, 200, 400], 5);
    }
    if (which === 'stress-queue' || which === 'stress-ceiling') {
      await stressQueue({ label: 'ceiling', workers: 8, conc: 100, total: 100_000, failRate: 0, durationMs: 10 });
      if (which === 'stress-ceiling') return;
      await stressQueue({ label: 'heavy-failures', workers: 4, conc: 50, total: 20_000, failRate: 0.5, durationMs: 10 });
      await stressQueue({ label: 'worker-crash', workers: 4, conc: 50, total: 20_000, failRate: 0, durationMs: 100, killWorkers: 2 });
    }
    if (which === 'stress-stream') await streamKill(30_000);
    if (which === 'stress-socket') await socketBench(10_000, [10, 20, 40, 80], 8);
  } finally {
    procs.forEach(stop);
    await wipe();
    redis.disconnect();
    process.exit(0); // spawned/detached handles would otherwise keep this alive
  }
})().catch((e) => (console.error(e), process.exit(1)));

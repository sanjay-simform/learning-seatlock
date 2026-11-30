import { readFileSync } from 'node:fs';
import { createServer as httpServer, IncomingMessage, ServerResponse } from 'node:http';
import { join } from 'node:path';
import { createAdapter } from '@socket.io/redis-adapter';
import { Queue, QueueEvents } from 'bullmq';
import { Server } from 'socket.io';
import {
  beat,
  GROUP,
  HEARTBEAT_MS,
  JobData,
  liveInstances,
  newRedis,
  PREFIX,
  QUEUE,
  STREAM,
  toObj,
} from './shared';

const MAX_BODY = 4096;
const STREAM_ID = /^\d+-\d+$/;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
export const clamp = (v: unknown, lo: number, hi: number, dflt: number): number =>
  typeof v === 'number' && Number.isFinite(v) ? Math.min(hi, Math.max(lo, v)) : dflt;

export async function readJson(req: IncomingMessage): Promise<Record<string, unknown>> {
  let size = 0;
  const chunks: Buffer[] = [];
  for await (const c of req as AsyncIterable<Buffer>) {
    size += c.length;
    if (size > MAX_BODY) throw new Error('body too large');
    chunks.push(c);
  }
  const parsed: unknown = chunks.length ? JSON.parse(Buffer.concat(chunks).toString()) : {};
  if (typeof parsed !== 'object' || parsed === null || Array.isArray(parsed)) throw new Error('bad body');
  return parsed as Record<string, unknown>;
}

export async function createServer(opts: { port: number; id: string }) {
  const { id } = opts;
  const redis = newRedis();
  const pub = newRedis();
  const sub = pub.duplicate();
  const queue = new Queue<JobData>(QUEUE, { connection: redis, prefix: PREFIX });
  const events = new QueueEvents(QUEUE, { connection: newRedis(), prefix: PREFIX });
  const streamConn = newRedis(); // dedicated: XREADGROUP BLOCK would stall the shared connection
  const sseClosers = new Set<() => void>();
  let running = true;
  const html = readFileSync(join(__dirname, '..', 'public', 'index.html'));

  const http = httpServer((req, res) => void route(req, res).catch((e: Error) => json(res, 400, { error: e.message })));
  const io = new Server(http, { transports: ['websocket'] });
  io.adapter(createAdapter(pub, sub)); // io.emit / rooms now span every server instance

  function json(res: ServerResponse, code: number, body: unknown) {
    res.writeHead(code, { 'content-type': 'application/json' }).end(JSON.stringify(body));
  }

  async function route(req: IncomingMessage, res: ServerResponse) {
    const url = new URL(req.url ?? '/', 'http://x');
    if (req.method === 'GET' && url.pathname === '/') {
      res.writeHead(200, { 'content-type': 'text/html' }).end(html);
    } else if (req.method === 'POST' && url.pathname === '/api/jobs') {
      const b = await readJson(req);
      const count = clamp(b['count'], 1, 1000, 1);
      const delayMs = clamp(b['delayMs'], 0, 60_000, 0);
      const data: JobData = {
        failRate: clamp(b['failRate'], 0, 1, 0),
        durationMs: clamp(b['durationMs'], 10, 10_000, 800),
      };
      const jobs = await queue.addBulk(
        Array.from({ length: count }, () => ({
          name: 'work',
          data,
          opts: {
            delay: delayMs,
            attempts: 3,
            backoff: { type: 'exponential', delay: 500 },
            removeOnComplete: { age: 300, count: 2000 },
            removeOnFail: { age: 300, count: 2000 },
          },
        })),
      );
      json(res, 202, { enqueued: jobs.length, ids: jobs.slice(0, 5).map((j) => j.id) });
    } else if (req.method === 'POST' && url.pathname === '/api/clear') {
      await queue.obliterate({ force: true });
      json(res, 200, { ok: true });
    } else if (req.method === 'GET' && url.pathname === '/api/stream') {
      // replay: read history from any id, independent of the consumer group
      const from = url.searchParams.get('from') ?? '0';
      if (from !== '0' && !STREAM_ID.test(from)) throw new Error('bad from');
      const count = clamp(Number(url.searchParams.get('count')), 1, 200, 50);
      const rows = await redis.xrange(STREAM, from === '0' ? '-' : from, '+', 'COUNT', count);
      json(res, 200, rows.map(([id, f]) => ({ id, ...toObj(f) })));
    } else if (req.method === 'GET' && url.pathname === '/api/sse') {
      await sse(req, res, url);
    } else {
      json(res, 404, { error: 'not found' });
    }
  }

  /**
   * SSE tail of the stream. The SSE `id:` IS the stream entry id, so a dropped EventSource reconnects with
   * Last-Event-ID and the server resumes from that exact entry: no gap, no duplicate.
   * ponytail: one XRANGE poll (500ms) per connection; a shared blocking tail if there are thousands of clients.
   */
  async function sse(req: IncomingMessage, res: ServerResponse, url: URL) {
    const hdr = req.headers['last-event-id'];
    let last = (typeof hdr === 'string' && hdr) || url.searchParams.get('from') || '';
    if (last && !STREAM_ID.test(last)) throw new Error('bad last-event-id');
    if (!last) last = (await redis.xrevrange(STREAM, '+', '-', 'COUNT', 1))[0]?.[0] ?? '0-0'; // live tail only
    res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache', connection: 'keep-alive' });
    res.write('retry: 1000\n\n');
    let busy = false;
    const poll = setInterval(() => {
      if (busy) return;
      busy = true;
      redis
        .xrange(STREAM, `(${last}`, '+', 'COUNT', 100)
        .then((rows) => {
          for (const [eid, f] of rows) {
            res.write(`id: ${eid}\nevent: stream\ndata: ${JSON.stringify({ id: eid, ...toObj(f) })}\n\n`);
            last = eid;
          }
        })
        .catch((e: Error) => console.error(`[${id}] sse poll failed`, e.message))
        .finally(() => (busy = false));
    }, 500);
    const ping = setInterval(() => res.write(': ping\n\n'), 15_000);
    const done = () => {
      clearInterval(poll);
      clearInterval(ping);
      sseClosers.delete(done);
      res.end();
    };
    sseClosers.add(done);
    req.on('close', done);
  }

  // Competing consumers: every server joins group GROUP, so each entry is delivered to exactly one of them.
  const handle = async (entryId: string, flat: string[]) => {
    io.local.emit('stream', { id: entryId, ...toObj(flat), consumer: id });
    await redis.xack(STREAM, GROUP, entryId); // un-acked entries stay pending and get reclaimed below
  };
  type Entries = Array<[string, string[]]>;
  async function consume() {
    while (running) {
      try {
        const res = (await streamConn.xreadgroup('GROUP', GROUP, id, 'COUNT', 20, 'BLOCK', 1000, 'STREAMS', STREAM, '>')) as
          | Array<[string, Entries]>
          | null;
        for (const [eid, f] of res?.[0]?.[1] ?? []) await handle(eid, f);
      } catch (e) {
        if (!running) return;
        console.error(`[${id}] stream consume failed`, (e as Error).message);
        await sleep(1000);
      }
    }
  }
  // a consumer that died mid-entry leaves it pending: take over anything idle > 10s
  const reclaim = setInterval(() => {
    redis
      .xautoclaim(STREAM, GROUP, id, 10_000, '0-0', 'COUNT', 20)
      .then(async (r) => {
        for (const [eid, f] of (r as [string, Entries])[1]) if (f) await handle(eid, f);
      })
      .catch((e: Error) => console.error(`[${id}] xautoclaim failed`, e.message));
  }, 5000);
  await redis.xgroup('CREATE', STREAM, GROUP, '$', 'MKSTREAM').catch((e: Error) => {
    if (!e.message.includes('BUSYGROUP')) throw e;
  });
  const consuming = consume();

  // Each server relays BullMQ events to ITS OWN clients only (io.local): with N servers, io.emit
  // would deliver every event N times. The adapter is used for what must span servers (chat).
  const relay = (state: string, jobId: string, extra: object = {}) =>
    io.local.emit('job', { id: jobId, state, ...extra });
  events.on('waiting', ({ jobId }) => relay('waiting', jobId));
  // BullMQ reports a failed attempt that will be retried as 'delayed' (attemptsMade > 0); 'failed' is final only.
  events.on('delayed', async ({ jobId }) => {
    const job = await queue.getJob(jobId);
    if (job && job.attemptsMade > 0) relay('retrying', jobId, { reason: job.failedReason, attempts: job.attemptsMade });
    else relay('delayed', jobId);
  });
  events.on('active', ({ jobId }) => relay('active', jobId));
  events.on('progress', ({ jobId, data }) => relay('active', jobId, { progress: data }));
  events.on('completed', ({ jobId, returnvalue }) => relay('completed', jobId, { result: returnvalue }));
  events.on('failed', ({ jobId, failedReason }) => relay('failed', jobId, { reason: failedReason }));
  events.on('stalled', ({ jobId }) => relay('stalled', jobId));

  io.on('connection', (socket) => {
    socket.emit('hello', { instance: id, socketId: socket.id });
    socket.on('chat', (msg: unknown) => {
      if (typeof msg !== 'string' || msg.length === 0 || msg.length > 200) return;
      io.emit('chat', { text: msg, fromInstance: id, sender: socket.id }); // crosses servers via Redis
    });
  });

  const tick = setInterval(() => {
    void (async () => {
      try {
        const clients = io.of('/').sockets.size;
        const [counts, len, pending] = await Promise.all([
          queue.getJobCounts(),
          redis.xlen(STREAM),
          redis.xpending(STREAM, GROUP) as Promise<[number, ...unknown[]]>,
        ]);
        await beat(redis, { kind: 'server', id, ts: Date.now(), clients, port: opts.port });
        io.local.emit('stats', { counts, stream: { len, pending: pending[0] }, instances: await liveInstances(redis) });
      } catch (e) {
        console.error(`[${id}] stats tick failed`, (e as Error).message);
      }
    })();
  }, HEARTBEAT_MS);

  await new Promise<void>((r) => http.listen(opts.port, r));
  const port = (http.address() as { port: number }).port;

  return {
    port,
    async close(): Promise<void> {
      running = false;
      clearInterval(tick);
      clearInterval(reclaim);
      sseClosers.forEach((c) => c());
      streamConn.disconnect(); // unblocks XREADGROUP
      await consuming;
      await io.close(); // also closes http
      await Promise.all([queue.close(), events.close()]);
      redis.disconnect();
      pub.disconnect();
      sub.disconnect();
    },
  };
}

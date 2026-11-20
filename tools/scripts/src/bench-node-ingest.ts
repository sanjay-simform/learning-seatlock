#!/usr/bin/env -S pnpm exec tsx
// Node baseline for the Go telemetry ingest benchmark (NOT a Nest service): same endpoint, validation rules,
// envelope shape and explicit-partition produce as apps/telemetry/internal/ingest, one produce wave per batch.
// Env: KAFKA_BROKERS, BENCH_TOPIC (required, run-scoped), BENCH_PORT (default 3006).
// Differences from Go: occurredAtMs = receive time (packEnvelope), causationId = correlationId, extra `type` header,
// ipHash omitted (no per-request hashing in the baseline).
import { createServer, type IncomingMessage } from 'node:http';
import { create } from '@bufbuild/protobuf';
import { EventKind, TelemetryEventSchema } from '@seatlock/contracts';
import { createTopics, KafkaProducer, packEnvelope, partitionForKey } from '@seatlock/messaging';
import { newId } from '@seatlock/logging';

const PARTS = 3;
const MAX_EVENTS = 500;
const MAX_BODY = 256 << 10;
const brokers = process.env['KAFKA_BROKERS'] ?? 'localhost:19092';
const topic = process.env['BENCH_TOPIC'];
if (!topic) throw new Error('BENCH_TOPIC is required');
const port = Number(process.env['BENCH_PORT'] ?? 3006);

const ID_RE = /^[A-Za-z0-9_-]{1,64}$/;
const KINDS: Record<string, EventKind> = {
  VIEW_SEATMAP: EventKind.VIEW_SEATMAP,
  HOLD_ATTEMPT: EventKind.HOLD_ATTEMPT,
  QUEUE_JOIN: EventKind.QUEUE_JOIN,
  PAGE_VIEW: EventKind.PAGE_VIEW,
};

interface InEvent { sessionId?: unknown; performanceId?: unknown; kind?: unknown; tsMs?: unknown; userAgent?: unknown }
interface Valid { sessionId: string; performanceId: string; kind: EventKind; tsMs: number; userAgent: string }

function validate(body: unknown, now: number): Valid[] | string {
  const evs = (body as { events?: unknown } | null)?.events;
  if (!Array.isArray(evs) || evs.length === 0 || evs.length > MAX_EVENTS) return `events must be 1..${MAX_EVENTS}`;
  const lo = now - 3_600_000, hi = now + 60_000;
  const out: Valid[] = [];
  for (const [i, raw] of (evs as InEvent[]).entries()) {
    const e = raw ?? {};
    if (typeof e.sessionId !== 'string' || !ID_RE.test(e.sessionId)) return `event ${i}: bad sessionId`;
    const perf = e.performanceId ?? '';
    if (typeof perf !== 'string' || (perf !== '' && !ID_RE.test(perf))) return `event ${i}: bad performanceId`;
    const kind = typeof e.kind === 'string' ? KINDS[e.kind] : undefined;
    if (kind === undefined) return `event ${i}: unknown kind`;
    if (typeof e.tsMs !== 'number' || !Number.isInteger(e.tsMs) || e.tsMs <= 0 || e.tsMs < lo || e.tsMs > hi) return `event ${i}: tsMs out of range`;
    const ua = e.userAgent ?? '';
    if (typeof ua !== 'string') return `event ${i}: bad userAgent`;
    out.push({ sessionId: e.sessionId, performanceId: perf, kind, tsMs: e.tsMs, userAgent: ua });
  }
  return out;
}

function readBody(req: IncomingMessage): Promise<string | undefined> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    let n = 0;
    req.on('data', (c: Buffer) => {
      n += c.length;
      if (n > MAX_BODY) { resolve(undefined); req.destroy(); return; }
      chunks.push(c);
    });
    req.on('end', () => resolve(Buffer.concat(chunks).toString('utf8')));
    req.on('error', reject);
  });
}

await createTopics(brokers, [{ topic, num_partitions: PARTS, replication_factor: 1, config: { 'retention.ms': '3600000' } }]);
const producer = new KafkaProducer({ 'bootstrap.servers': brokers });
await producer.connect();

const server = createServer((req, res) => {
  void (async () => {
    const reply = (code: number, text: string): void => { res.writeHead(code, { 'Content-Type': 'application/json' }); res.end(text); };
    if (req.method === 'GET' && req.url === '/health') return reply(200, '');
    if (req.method !== 'POST' || req.url !== '/v1/events') return reply(404, '');
    try {
      const text = await readBody(req);
      if (text === undefined) return reply(400, 'invalid body');
      let parsed: unknown;
      try { parsed = JSON.parse(text); } catch { return reply(400, 'invalid body'); }
      const valid = validate(parsed, Date.now());
      if (typeof valid === 'string') return reply(400, valid);
      const hdr = req.headers['x-correlation-id'];
      const corr = typeof hdr === 'string' && ID_RE.test(hdr) ? hdr : newId();
      await Promise.all(valid.map((e) => {
        const packed = packEnvelope(TelemetryEventSchema, create(TelemetryEventSchema, { ...e, tsMs: BigInt(e.tsMs) }), { correlationId: corr, causationId: corr });
        return producer.send(topic, e.sessionId, packed, partitionForKey(e.sessionId, PARTS));
      }));
      reply(202, `{"accepted":${valid.length}}\n`);
    } catch (err) {
      console.error('ingest failed', err);
      reply(503, 'Service Unavailable');
    }
  })();
});
server.listen(port, () => console.log(`node ingest baseline on :${port} topic ${topic}`));

for (const sig of ['SIGINT', 'SIGTERM'] as const) {
  process.on(sig, () => { server.close(); void producer.disconnect().then(() => process.exit(0)); });
}

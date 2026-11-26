import Redis from 'ioredis';

export const QUEUE = 'lab-jobs';
export const PREFIX = 'lab'; // BullMQ key prefix; keeps clear of seatlock's Redis keys
export const INSTANCES_KEY = 'lab:instances'; // hash: id -> JSON heartbeat (servers + workers)
export const STREAM = 'lab:stream'; // Redis Stream: append-only job lifecycle log (replayable)
export const GROUP = 'lab-audit'; // consumer group: each entry goes to exactly ONE server instance
export const STREAM_MAXLEN = 10_000;
export const HEARTBEAT_MS = 1000;
export const STALE_MS = 3500;

export const redisUrl = (): string => process.env['REDIS_URL'] ?? 'redis://localhost:16379';

/** BullMQ blocking connections require maxRetriesPerRequest: null. */
export const newRedis = (): Redis => new Redis(redisUrl(), { maxRetriesPerRequest: null });

export interface JobData {
  failRate: number; // 0..1 probability one attempt throws
  durationMs: number; // base processing time
}

export interface JobResult {
  worker: string;
  ms: number;
}

export interface Heartbeat {
  kind: 'server' | 'worker';
  id: string;
  ts: number;
  clients?: number; // server: connected sockets on this instance
  port?: number;
  processed?: number; // worker: jobs finished (ok or failed attempt)
  active?: number; // worker: in-flight
}

export const beat = (r: Redis, hb: Heartbeat): Promise<number> =>
  r.hset(INSTANCES_KEY, `${hb.kind}:${hb.id}`, JSON.stringify(hb));

export async function liveInstances(r: Redis): Promise<Heartbeat[]> {
  const all = await r.hgetall(INSTANCES_KEY);
  const now = Date.now();
  const live: Heartbeat[] = [];
  for (const [field, raw] of Object.entries(all)) {
    const hb = JSON.parse(raw) as Heartbeat;
    if (now - hb.ts > STALE_MS) void r.hdel(INSTANCES_KEY, field); // lazily drop dead ones
    else live.push(hb);
  }
  return live.sort((a, b) => `${a.kind}${a.id}`.localeCompare(`${b.kind}${b.id}`));
}

export const publish = (r: Redis, type: string, fields: Record<string, string | number>): Promise<unknown> =>
  r.xadd(STREAM, 'MAXLEN', '~', STREAM_MAXLEN, '*', 'type', type, ...Object.entries(fields).flatMap(([k, v]) => [k, String(v)]));

/** Redis returns stream fields as a flat [k, v, k, v...] array. */
export function toObj(flat: string[]): Record<string, string> {
  const o: Record<string, string> = {};
  for (let i = 0; i + 1 < flat.length; i += 2) o[flat[i] as string] = flat[i + 1] as string;
  return o;
}

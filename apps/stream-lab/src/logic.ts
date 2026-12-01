// Pure pipeline logic (no I/O): world, vehicle motion, zones, anomaly rules, percentiles.
export const GX = 12;
export const GY = 8; // world = 12 x 8 km, one zone per km^2
export const VEHICLES = 1000;
export const SHARDS = 4;
export const SPEEDING_KMH = 90;
export const STOPPED_MS = 30_000;
export const ALERT_COOLDOWN_MS = 30_000;

export interface Ping {
  i: number; // vehicle index
  x: number; // km
  y: number; // km
  v: number; // km/h
  ts: number; // publish time, ms
}

export interface Vehicle {
  x: number;
  y: number;
  heading: number;
  cruise: number; // km/h
  lastTs: number;
  stopUntil: number; // epoch ms, 0 = not stopped
  nextStop: number; // epoch ms a "stalled" vehicle stops next, 0 = never
}

export const vehicleId = (i: number): string => `v-${String(i).padStart(4, '0')}`;
export const shardOf = (i: number): number => i % SHARDS;
export const zoneOf = (x: number, y: number): number =>
  Math.min(GY - 1, Math.max(0, Math.floor(y))) * GX + Math.min(GX - 1, Math.max(0, Math.floor(x)));

/** 1% reckless (100-130 km/h), 1% stalled-class (stops 45s every ~90s), rest 20-60 km/h. */
export function makeVehicle(i: number, now: number, rnd: () => number = Math.random): Vehicle {
  const reckless = i % 100 === 7;
  const stalled = i % 100 === 13;
  return {
    x: rnd() * GX,
    y: rnd() * GY,
    heading: rnd() * Math.PI * 2,
    cruise: reckless ? 100 + rnd() * 30 : 20 + rnd() * 40,
    lastTs: now,
    stopUntil: 0,
    nextStop: stalled ? now + 10_000 + rnd() * 60_000 : 0,
  };
}

/** Advance one vehicle to `now` and return its ping. Mutates `v`. */
export function stepVehicle(i: number, v: Vehicle, now: number, rnd: () => number = Math.random): Ping {
  const dtH = Math.min(5, (now - v.lastTs) / 1000) / 3600;
  v.lastTs = now;
  if (v.nextStop && now >= v.nextStop && v.stopUntil === 0) {
    v.stopUntil = now + 45_000;
    v.nextStop = now + 45_000 + 45_000 + rnd() * 30_000;
  }
  if (v.stopUntil && now >= v.stopUntil) v.stopUntil = 0;
  const speed = v.stopUntil ? 0 : v.cruise;
  if (rnd() < 0.05) v.heading += (rnd() - 0.5) * 1.4;
  v.x += Math.cos(v.heading) * speed * dtH;
  v.y += Math.sin(v.heading) * speed * dtH;
  if (v.x < 0 || v.x > GX) {
    v.heading = Math.PI - v.heading;
    v.x = Math.min(GX, Math.max(0, v.x));
  }
  if (v.y < 0 || v.y > GY) {
    v.heading = -v.heading;
    v.y = Math.min(GY, Math.max(0, v.y));
  }
  return { i, x: v.x, y: v.y, v: speed, ts: now };
}

export interface Alert {
  kind: 'speeding' | 'stopped';
  i: number;
  v: number;
  at: number;
}

/** Stateful per-vehicle rules; needs per-vehicle ordering (one consumer per shard). Event time = ping.ts. */
export class AnomalyDetector {
  private stoppedSince = new Map<number, number>();
  private lastAlert = new Map<string, number>();

  observe(p: Ping): Alert[] {
    const out: Alert[] = [];
    if (p.v > SPEEDING_KMH && this.cooled(`s${p.i}`, p.ts)) out.push({ kind: 'speeding', i: p.i, v: p.v, at: p.ts });
    if (p.v < 1) {
      const since = this.stoppedSince.get(p.i) ?? p.ts;
      this.stoppedSince.set(p.i, since);
      if (p.ts - since >= STOPPED_MS && this.cooled(`t${p.i}`, p.ts)) out.push({ kind: 'stopped', i: p.i, v: p.v, at: p.ts });
    } else {
      this.stoppedSince.delete(p.i);
    }
    return out;
  }

  private cooled(key: string, ts: number): boolean {
    const last = this.lastAlert.get(key);
    if (last !== undefined && ts - last < ALERT_COOLDOWN_MS) return false;
    this.lastAlert.set(key, ts);
    return true;
  }
}

export function percentile(sorted: readonly number[], q: number): number {
  if (sorted.length === 0) return 0;
  return sorted[Math.min(sorted.length - 1, Math.ceil(q * sorted.length) - 1)] ?? 0;
}

const isObj = (x: unknown): x is Record<string, unknown> => typeof x === 'object' && x !== null && !Array.isArray(x);
const num = (x: unknown): x is number => typeof x === 'number' && Number.isFinite(x);

/** Trust nothing off the wire: JSON.parse accepts null, arrays and wrong types. */
export function isPing(x: unknown): x is Ping {
  return isObj(x) && Number.isInteger(x['i']) && (x['i'] as number) >= 0 && (x['i'] as number) < VEHICLES && num(x['x']) && num(x['y']) && num(x['v']) && num(x['ts']);
}

export interface Control {
  rate?: number; // target pings/s
  burst?: boolean; // 5x rate for 5s
  slow?: boolean; // anomaly consumer sleeps per message
}

/** Keeps only well-typed fields; anything else is dropped. */
export function parseControl(x: unknown): Control {
  const c: Control = {};
  if (!isObj(x)) return c;
  if (num(x['rate'])) c.rate = x['rate'];
  if (x['burst'] === true) c.burst = true;
  if (typeof x['slow'] === 'boolean') c.slow = x['slow'];
  return c;
}

/** Shape check for results published by the other roles (the ui process is a trust boundary too). */
export function isOutMsg(x: unknown): boolean {
  if (!isObj(x)) return false;
  switch (x['k']) {
    case 'pub': return num(x['perSec']);
    case 'rate': return num(x['perSec']) && typeof x['role'] === 'string';
    case 'agg': return num(x['perSec']) && num(x['p50']) && num(x['p99']) && Array.isArray(x['zones']) && x['zones'].length === GX * GY && x['zones'].every(num);
    case 'alert': return (x['kind'] === 'speeding' || x['kind'] === 'stopped') && num(x['i']) && num(x['v']) && num(x['at']);
    default: return false;
  }
}

import { Inject, Injectable } from '@nestjs/common';
import { orderRedisKey, orderRevokedRedisKey, type Redis } from '@seatlock/messaging';
import { SAFE_ID } from './safe-id.pipe.js';

export const GATE_REDIS = 'GATE_REDIS';
export const MAX_MANIFEST_TICKETS = 50_000;
const CHUNK = 500;

export interface GateManifest {
  readonly revoked: string[];
  readonly generatedAtMs: number;
  /** true when the revoked set exceeded MAX_MANIFEST_TICKETS: revoked is the first MAX in sorted-orderId order, the rest are omitted. */
  readonly truncated: boolean;
}

export interface OrderForTickets {
  readonly status: string;
  readonly performanceId: string;
  readonly seatIds: string[];
  readonly revoked: boolean;
}

/** Projector writes `seatIds` as a JSON array string; anything else (or non-SAFE seat ids) is skipped. */
export function parseSeatIds(raw: string | undefined | null): string[] {
  if (!raw) return [];
  try {
    const v: unknown = JSON.parse(raw);
    return Array.isArray(v) ? v.filter((s): s is string => typeof s === 'string' && SAFE_ID.test(s)) : [];
  } catch {
    return [];
  }
}

@Injectable()
export class GateQueryService {
  constructor(@Inject(GATE_REDIS) private readonly redis: Redis) {}

  /** undefined when the order is unknown. */
  async getOrderForTickets(orderId: string): Promise<OrderForTickets | undefined> {
    const h = await this.redis.hgetall(orderRedisKey(orderId));
    if (!h['status']) return undefined;
    const performanceId = h['performanceId'] ?? '';
    const revoked = performanceId !== '' && (await this.redis.sismember(orderRevokedRedisKey(performanceId), orderId)) === 1;
    return { status: h['status'], performanceId, seatIds: parseSeatIds(h['seatIds']), revoked };
  }

  async manifest(performanceId: string, nowMs: number): Promise<GateManifest> {
    const orderIds = (await this.redis.smembers(orderRevokedRedisKey(performanceId))).sort();
    const revoked: string[] = [];
    let truncated = false;
    for (let i = 0; i < orderIds.length && !truncated; i += CHUNK) {
      const chunk = orderIds.slice(i, i + CHUNK);
      const p = this.redis.pipeline();
      for (const id of chunk) p.hget(orderRedisKey(id), 'seatIds');
      const res = (await p.exec()) ?? [];
      for (const [j, id] of chunk.entries()) {
        const [err, raw] = res[j] ?? [new Error('missing pipeline result'), null];
        if (err) throw err;
        for (const seat of new Set(parseSeatIds(raw as string | null))) {
          if (revoked.length >= MAX_MANIFEST_TICKETS) { truncated = true; break; }
          revoked.push(`${id}:${seat}`);
        }
        if (truncated) break;
      }
    }
    return { revoked, generatedAtMs: nowMs, truncated };
  }
}

import { Inject, Injectable } from '@nestjs/common';
import { applyScan, initialGateState, ticketView, type GateState } from '@seatlock/domain';
import { gateDuplicatesKey, gateEnteredKey, gateScansKey, gateTicketKey, orderRedisKey, orderRevokedRedisKey, type Redis } from '@seatlock/messaging';
import { SAFE_ID } from './safe-id.pipe.js';

export const GATE_REDIS = 'GATE_REDIS';
export const MAX_MANIFEST_TICKETS = 50_000;
export const MAX_REPORT_TICKETS = 50_000;
const CHUNK = 500;
const REJECTIONS = ['REJECTED_INVALID', 'REJECTED_REVOKED', 'REJECTED_DUPLICATE_LOCAL'] as const;

export interface GateReport {
  readonly entered: number;
  readonly duplicates: { ticketId: string; entryCount: number; first: { gateId: string; deviceSeq: number; scannedAtMs: number } }[];
  readonly scannedAfterRevocation: string[];
  readonly rejected: Record<(typeof REJECTIONS)[number], number>;
  /** true when the entered/duplicate sets exceeded MAX_REPORT_TICKETS: duplicates and scannedAfterRevocation cover only the first MAX read. */
  readonly truncated: boolean;
}

async function execAll(p: { exec(): Promise<[Error | null, unknown][] | null> }): Promise<unknown[]> {
  return ((await p.exec()) ?? []).map(([err, v]) => {
    if (err) throw err;
    return v;
  });
}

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

  /** Counts are derived here (the projection stores identities, never counters). */
  async report(performanceId: string): Promise<GateReport> {
    const entered = await this.redis.scard(gateEnteredKey(performanceId));
    const rejected = { REJECTED_INVALID: 0, REJECTED_REVOKED: 0, REJECTED_DUPLICATE_LOCAL: 0 };
    // ponytail: HVALS loads every scan outcome (one per scan); HSCAN in chunks if a performance's scan volume gets large.
    for (const outcome of await this.redis.hvals(gateScansKey(performanceId))) {
      if ((REJECTIONS as readonly string[]).includes(outcome)) rejected[outcome as (typeof REJECTIONS)[number]]++;
    }

    let truncated = entered > MAX_REPORT_TICKETS;
    const ids = new Set<string>();
    let cursor = '0';
    do {
      const [next, batch] = await this.redis.sscan(gateEnteredKey(performanceId), cursor, 'COUNT', CHUNK);
      cursor = next;
      for (const id of batch) if (ids.size < MAX_REPORT_TICKETS) ids.add(id);
    } while (cursor !== '0' && ids.size < MAX_REPORT_TICKETS);
    const tickets = [...ids].sort();
    const revokedKey = orderRevokedRedisKey(performanceId);
    const scannedAfterRevocation: string[] = [];
    for (let i = 0; i < tickets.length; i += CHUNK) {
      const chunk = tickets.slice(i, i + CHUNK);
      const p = this.redis.pipeline();
      for (const t of chunk) p.sismember(revokedKey, t.split(':')[0] ?? '');
      (await execAll(p)).forEach((v, j) => { if (v === 1) scannedAfterRevocation.push(chunk[j] as string); });
    }

    const dupAll = (await this.redis.smembers(gateDuplicatesKey(performanceId))).sort();
    if (dupAll.length > MAX_REPORT_TICKETS) truncated = true;
    const dups = dupAll.slice(0, MAX_REPORT_TICKETS);
    const duplicates: GateReport['duplicates'] = [];
    for (let i = 0; i < dups.length; i += CHUNK) {
      const chunk = dups.slice(i, i + CHUNK);
      const p = this.redis.pipeline();
      for (const t of chunk) p.hgetall(gateTicketKey(performanceId, t));
      (await execAll(p)).forEach((h, j) => {
        const ticketId = chunk[j] as string;
        // Reuse the domain fold so "first" and the entry count follow the reference semantics exactly.
        let state: GateState = initialGateState;
        for (const [field, ms] of Object.entries(h as Record<string, string>)) {
          const at = field.lastIndexOf('#');
          state = applyScan(state, {
            performanceId, ticketId, gateId: field.slice(0, at), deviceSeq: Number(field.slice(at + 1)), scannedAtMs: Number(ms), outcome: 'ACCEPTED',
          });
        }
        const view = ticketView(state, performanceId, ticketId);
        if (view) duplicates.push({ ticketId, entryCount: view.entryCount, first: view.first });
      });
    }
    return { entered, duplicates, scannedAfterRevocation, rejected, truncated };
  }
}

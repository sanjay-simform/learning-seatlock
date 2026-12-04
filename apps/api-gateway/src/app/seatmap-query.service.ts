// Reads the derived read model only -- never touches seat-writer or the event
// log directly. See .claude/rules/architecture.md's service boundary table.

import { Injectable } from '@nestjs/common';
import {
  createRedisClient,
  seatMapRedisKey,
  type Redis,
} from '@seatlock/messaging';
import { publicSeatMap, type PublicSeat } from '@seatlock/seat-map-codec';

@Injectable()
export class SeatmapQueryService {
  private readonly redis: Redis = createRedisClient();

  /** Public view: holdId is stripped (it is the checkout capability, see apps/api-gateway/CLAUDE.md). */
  async getSeatMap(performanceId: string): Promise<PublicSeat[]> {
    const hash = await this.redis.hgetall(seatMapRedisKey(performanceId));
    return publicSeatMap(hash);
  }

  /** Catalog for the web home page: every performance with a seat map, with status counts.
   *  SCAN, not KEYS (never blocks Redis); scans the whole keyspace, then caps the result so a huge dev keyspace cannot make the response unbounded. */
  async listPerformances(limit = 500): Promise<PerformanceSummary[]> {
    const prefix = seatMapRedisKey('');
    const ids: string[] = [];
    let cursor = '0';
    do {
      const [next, keys] = await this.redis.scan(
        cursor,
        'MATCH',
        `${prefix}*`,
        'COUNT',
        200,
      );
      cursor = next;
      for (const k of keys) ids.push(k.slice(prefix.length));
    } while (cursor !== '0');
    const out: PerformanceSummary[] = [];
    for (const performanceId of ids.slice(0, limit).sort()) {
      const seats = publicSeatMap(
        await this.redis.hgetall(seatMapRedisKey(performanceId)),
      );
      const count = (s: PublicSeat['status']) =>
        seats.filter((x) => x.status === s).length;
      out.push({
        performanceId,
        total: seats.length,
        available: count('AVAILABLE'),
        held: count('HELD'),
        sold: count('SOLD'),
        cancelled: count('CANCELLED'),
      });
    }
    return out;
  }
}

export interface PerformanceSummary {
  readonly performanceId: string;
  readonly total: number;
  readonly available: number;
  readonly held: number;
  readonly sold: number;
  readonly cancelled: number;
}

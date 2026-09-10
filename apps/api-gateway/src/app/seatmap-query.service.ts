// Reads the derived read model only -- never touches seat-writer or the event
// log directly. See .claude/rules/architecture.md's service boundary table.

import { Injectable } from '@nestjs/common';
import { createRedisClient, seatMapRedisKey, type Redis } from '@seatlock/messaging';
import { parseSeatMapHash, type SeatMapRow } from '@seatlock/seat-map-codec';

@Injectable()
export class SeatmapQueryService {
  private readonly redis: Redis = createRedisClient();

  async getSeatMap(performanceId: string): Promise<SeatMapRow[]> {
    const hash = await this.redis.hgetall(seatMapRedisKey(performanceId));
    return Object.values(parseSeatMapHash(hash));
  }
}

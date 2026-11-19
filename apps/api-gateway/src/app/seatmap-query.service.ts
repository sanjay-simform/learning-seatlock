// Reads the derived read model only -- never touches seat-writer or the event
// log directly. See .claude/rules/architecture.md's service boundary table.

import { Injectable } from '@nestjs/common';
import { createRedisClient, seatMapRedisKey, type Redis } from '@seatlock/messaging';
import { publicSeatMap, type PublicSeat } from '@seatlock/seat-map-codec';

@Injectable()
export class SeatmapQueryService {
  private readonly redis: Redis = createRedisClient();

  /** Public view: holdId is stripped (it is the checkout capability, see apps/api-gateway/CLAUDE.md). */
  async getSeatMap(performanceId: string): Promise<PublicSeat[]> {
    const hash = await this.redis.hgetall(seatMapRedisKey(performanceId));
    return publicSeatMap(hash);
  }
}

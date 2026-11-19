import { Injectable } from '@nestjs/common';
import { createRedisClient, orderRedisKey, type Redis } from '@seatlock/messaging';

export interface OrderView {
  readonly orderId: string;
  readonly status: string;
  readonly performanceId: string;
  readonly holdId: string;
  readonly updatedAtMs: number;
}

@Injectable()
export class OrderQueryService {
  private readonly redis: Redis = createRedisClient();

  /** Reads the projector-written `order:<id>` hash; undefined when unknown. */
  async getOrder(orderId: string): Promise<OrderView | undefined> {
    const h = await this.redis.hgetall(orderRedisKey(orderId));
    if (!h['status']) return undefined;
    return {
      orderId,
      status: h['status'],
      performanceId: h['performanceId'] ?? '',
      holdId: h['holdId'] ?? '',
      updatedAtMs: Number(h['updatedAtMs'] ?? 0),
    };
  }
}

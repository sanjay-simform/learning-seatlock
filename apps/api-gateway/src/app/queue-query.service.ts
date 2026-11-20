import { Injectable } from '@nestjs/common';
import { createRedisClient, waitingRoomQueueKey, waitingRoomTicketKey, type Redis } from '@seatlock/messaging';

export interface TicketView {
  readonly status: string;
  /** 1-based; only while WAITING and still in the queue zset. */
  readonly position?: number;
  readonly admittedUntilMs?: number;
}

@Injectable()
export class QueueQueryService {
  private readonly redis: Redis = createRedisClient();

  /** Reads the projector-written ticket hash (+ ZRANK while WAITING); undefined when unknown. */
  async getTicket(performanceId: string, ticketId: string): Promise<TicketView | undefined> {
    const h = await this.redis.hgetall(waitingRoomTicketKey(performanceId, ticketId));
    const status = h['status'];
    if (!status) return undefined;
    const until = h['admittedUntilMs'];
    const rank = status === 'WAITING' ? await this.redis.zrank(waitingRoomQueueKey(performanceId), ticketId) : null;
    return {
      status,
      ...(rank !== null ? { position: rank + 1 } : {}),
      ...(until !== undefined && until !== '' ? { admittedUntilMs: Number(until) } : {}),
    };
  }
}

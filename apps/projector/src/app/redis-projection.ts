// Redis half of the seat-map projection, consumed on its own group
// (seatlock.projector.seatmap-redis) so it can be dropped and rebuilt
// independently of the Postgres half -- see docs/specs/phase-3-independent-projections.md.

import type { Message, Redis } from '@seatlock/messaging';
import { seatMapRedisKey, unpackEnvelope } from '@seatlock/messaging';
import { decodeEvent, holdFields, releaseFields, seedFields } from '@seatlock/seat-map-codec';
import { createLogger, runWithCorrelation } from '@seatlock/logging';

const log = createLogger({ service: 'projector-redis' });

export function createRedisProjectionHandler(redis: Redis): (message: Message) => Promise<void> {
  return async (message) => {
    if (!message.value) {
      log.warn({ offset: message.offset }, 'message with no value, skipping');
      return;
    }
    const envelope = unpackEnvelope(message.value);
    const event = decodeEvent(envelope);
    if (!event) {
      log.warn({ type: envelope.type }, 'unrecognized event type, skipping');
      return;
    }

    await runWithCorrelation({ correlationId: envelope.correlationId, causationId: envelope.eventId }, async () => {
      switch (event.type) {
        case 'PerformanceSeeded':
          await redis.hset(seatMapRedisKey(event.performanceId), seedFields(event.seats));
          break;
        case 'SeatsHeld':
          await redis.hset(seatMapRedisKey(event.performanceId), holdFields(event.seatIds, event.holdId));
          break;
        case 'HoldExpired':
          await redis.hset(seatMapRedisKey(event.performanceId), releaseFields(event.seatIds));
          break;
        case 'PerformanceSeedRejected':
        case 'SeatsHeldRejected':
        case 'HoldExpireRejected':
          break; // rejections carry no projection change
      }

      log.info({ eventType: event.type, performanceId: event.performanceId }, 'projected (redis)');
    });
  };
}

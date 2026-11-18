// Postgres half of the seat-map projection, consumed on its own group
// (seatlock.projector.seatmap-postgres) so it can be dropped and rebuilt
// independently of the Redis half -- see docs/specs/phase-3-independent-projections.md.
// Every write is idempotent (ON CONFLICT DO UPDATE / natural-key update);
// see .claude/rules/event-sourcing.md#idempotency.

import type { Message } from '@seatlock/messaging';
import { unpackEnvelope } from '@seatlock/messaging';
import type { SeatProjectionRepository } from '@seatlock/persistence';
import { decodeEvent } from '@seatlock/seat-map-codec';
import { createLogger, runWithCorrelation } from '@seatlock/logging';

const log = createLogger({ service: 'projector-postgres' });

export function createPostgresProjectionHandler(repo: SeatProjectionRepository): (message: Message) => Promise<void> {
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
          await repo.upsertMany(
            event.seats.map((seat) => ({
              performanceId: event.performanceId,
              seatId: seat.seatId,
              section: seat.section,
              priceTierId: seat.priceTierId,
              status: 'AVAILABLE' as const,
              holdId: null,
            })),
          );
          break;
        case 'SeatsHeld': {
          const affected = await repo.markHeld(event.performanceId, event.seatIds, event.holdId);
          if (affected !== event.seatIds.length) {
            log.error(
              { performanceId: event.performanceId, seatIds: event.seatIds, affected },
              'markHeld affected fewer rows than expected -- projection is missing a seed row',
            );
          }
          break;
        }
        case 'HoldExpired': {
          const affected = await repo.markAvailable(event.performanceId, event.seatIds);
          if (affected !== event.seatIds.length) {
            log.error(
              { performanceId: event.performanceId, seatIds: event.seatIds, affected },
              'markAvailable affected fewer rows than expected -- projection is missing a seed row',
            );
          }
          break;
        }
        case 'ReservationConfirmed': {
          const affected = await repo.markSold(event.performanceId, event.seatIds, event.holdId);
          if (affected !== event.seatIds.length) {
            log.error(
              { performanceId: event.performanceId, seatIds: event.seatIds, affected },
              'markSold affected fewer rows than expected -- projection is missing a seed row',
            );
          }
          break;
        }
        case 'PerformanceCancelled': {
          const affected = await repo.markCancelled(event.performanceId, event.seatIds);
          if (affected !== event.seatIds.length) {
            log.error(
              { performanceId: event.performanceId, seatIds: event.seatIds, affected },
              'markCancelled affected fewer rows than expected -- projection is missing a seed row',
            );
          }
          break;
        }
        case 'PerformanceSeedRejected':
        case 'SeatsHeldRejected':
        case 'HoldExpireRejected':
        case 'HoldConfirmRejected':
          break; // rejections carry no projection change
      }

      log.info({ eventType: event.type, performanceId: event.performanceId }, 'projected (postgres)');
    });
  };
}

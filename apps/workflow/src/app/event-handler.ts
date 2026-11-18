import { create } from '@bufbuild/protobuf';
import { HoldExpiryTimerSchema, NotifyEmailSchema } from '@seatlock/contracts';
import { createLogger, runWithCorrelation } from '@seatlock/logging';
import { packEnvelope, topology, unpackEnvelope, type Message, type WorkQueue } from '@seatlock/messaging';
import { decodeEvent } from '@seatlock/seat-map-codec';
import { stats } from './stats.js';
import { timerDelayMs } from './timer.js';

const log = createLogger({ service: 'workflow' });
const { queues } = topology();

export function createEventHandler(queue: WorkQueue): (message: Message) => Promise<void> {
  return async (message) => {
    if (!message.value) return;
    const envelope = unpackEnvelope(message.value);
    const event = decodeEvent(envelope);
    if (!event) return;
    const meta = { correlationId: envelope.correlationId, causationId: envelope.eventId };

    await runWithCorrelation(meta, async () => {
      switch (event.type) {
        case 'SeatsHeld':
          if (event.expiresAtMs !== undefined) {
            await queue.publish(
              queues.holdExpire.routingKey,
              packEnvelope(
                HoldExpiryTimerSchema,
                create(HoldExpiryTimerSchema, {
                  performanceId: event.performanceId,
                  holdId: event.holdId,
                  expiresAtMs: BigInt(event.expiresAtMs),
                }),
                meta,
              ),
              { delayMs: timerDelayMs(event.expiresAtMs, Date.now()) },
            );
            stats.timersArmed++;
          }
          await notify(queue, 'HOLD_PLACED', event.performanceId, event.holdId, event.seatIds, meta);
          break;
        case 'HoldExpired':
          await notify(queue, 'HOLD_EXPIRED', event.performanceId, event.holdId, event.seatIds, meta);
          break;
        case 'HoldExpireRejected':
          // Rejected because the workflow's own clock was behind expiresAtMs when the timer
          // fired (clock stepped back, a different workflow instance, or an early broker
          // delivery); there is no re-arm, so the hold stays HELD until something else frees
          // it. Visible here only.
          if (event.reason === 'NOT_YET_EXPIRED') {
            log.warn(
              { performanceId: event.performanceId, holdId: event.holdId, reason: event.reason },
              'ExpireHold rejected NOT_YET_EXPIRED: hold stays HELD (no re-arm)',
            );
          }
          return;
        default:
          return;
      }
      log.info({ eventType: event.type, performanceId: event.performanceId }, 'workflow handled event');
    });
  };
}

function notify(
  queue: WorkQueue,
  kind: 'HOLD_PLACED' | 'HOLD_EXPIRED',
  performanceId: string,
  holdId: string,
  seatIds: readonly string[],
  meta: { correlationId: string; causationId: string },
): Promise<void> {
  return queue.publish(
    queues.notifyEmail.routingKey,
    packEnvelope(NotifyEmailSchema, create(NotifyEmailSchema, { kind, performanceId, holdId, seatIds: [...seatIds] }), meta),
  );
}

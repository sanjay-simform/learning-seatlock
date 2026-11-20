import { Controller } from '@nestjs/common';
import { EventPattern, Payload } from '@nestjs/microservices';
import { WAITING_ROOM_TOPIC, unpackEnvelope } from '@seatlock/messaging';
import { decodeWaitingRoomEvent } from '@seatlock/waiting-room-codec';
import { createLogger, runWithCorrelation } from '@seatlock/logging';
import { QueueGateway } from './queue.gateway.js';

@Controller()
export class WaitingRoomPushController {
  private readonly log = createLogger({ service: 'realtime-gateway' });

  constructor(private readonly gateway: QueueGateway) {}

  /** A malformed known-type fact throws (WaitingRoomCodecError), same policy as RealtimeProjectionController. */
  @EventPattern(WAITING_ROOM_TOPIC)
  async handleEvent(@Payload() data: Buffer): Promise<void> {
    const envelope = unpackEnvelope(data);
    const event = decodeWaitingRoomEvent(envelope);
    if (!event) return;

    await runWithCorrelation(
      { correlationId: envelope.correlationId, causationId: envelope.eventId },
      async () => {
        switch (event.type) {
          case 'TicketAdmitted':
            this.gateway.emitToRoom(`queue:${event.performanceId}`, 'queue.progress', {
              performanceId: event.performanceId,
              admittedSeq: event.seq,
            });
            this.gateway.emitToRoom(`ticket:${event.ticketId}`, 'queue.admitted', {
              performanceId: event.performanceId,
              ticketId: event.ticketId,
              admittedUntilMs: event.admittedUntilMs,
            });
            break;
          case 'AdmissionExpired':
            this.gateway.emitToRoom(`ticket:${event.ticketId}`, 'queue.expired', {
              performanceId: event.performanceId,
              ticketId: event.ticketId,
            });
            break;
          default:
            return; // QueueJoined / TicketLeft: not pushed
        }
        this.log.info({ eventType: event.type, performanceId: event.performanceId }, 'pushed to room');
      },
    );
  }
}

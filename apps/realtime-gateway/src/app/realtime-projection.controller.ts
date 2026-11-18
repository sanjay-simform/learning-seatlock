import { Controller } from '@nestjs/common';
import { EventPattern, Payload } from '@nestjs/microservices';
import { EVENTS_TOPIC, unpackEnvelope } from '@seatlock/messaging';
import { decodeEvent } from '@seatlock/seat-map-codec';
import { createLogger, runWithCorrelation } from '@seatlock/logging';
import { SeatMapGateway } from './seat-map.gateway.js';

@Controller()
export class RealtimeProjectionController {
  private readonly log = createLogger({ service: 'realtime-gateway' });

  constructor(private readonly gateway: SeatMapGateway) {}

  @EventPattern(EVENTS_TOPIC)
  async handleEvent(@Payload() data: Buffer): Promise<void> {
    const envelope = unpackEnvelope(data);
    const event = decodeEvent(envelope);
    if (!event) return;

    await runWithCorrelation(
      { correlationId: envelope.correlationId, causationId: envelope.eventId },
      async () => {
        switch (event.type) {
          case 'PerformanceSeeded':
            this.gateway.pushDelta(
              event.performanceId,
              event.seats.map((seat) => ({
                seatId: seat.seatId,
                section: seat.section,
                priceTierId: seat.priceTierId,
                status: 'AVAILABLE' as const,
                holdId: null,
              })),
            );
            break;
          case 'SeatsHeld':
            this.gateway.pushDelta(
              event.performanceId,
              event.seatIds.map((seatId) => ({ seatId, status: 'HELD' as const, holdId: event.holdId })),
            );
            break;
          case 'HoldExpired':
            this.gateway.pushDelta(
              event.performanceId,
              event.seatIds.map((seatId) => ({ seatId, status: 'AVAILABLE' as const, holdId: null })),
            );
            break;
          case 'ReservationConfirmed':
            this.gateway.pushDelta(
              event.performanceId,
              event.seatIds.map((seatId) => ({ seatId, status: 'SOLD' as const, holdId: event.holdId })),
            );
            break;
          case 'PerformanceCancelled':
            this.gateway.pushDelta(
              event.performanceId,
              event.seatIds.map((seatId) => ({ seatId, status: 'CANCELLED' as const, holdId: null })),
            );
            break;
          case 'PerformanceSeedRejected':
          case 'SeatsHeldRejected':
          case 'HoldExpireRejected':
          case 'HoldConfirmRejected':
            break; // nothing to push -- the acting client already sees the REST response
        }
        this.log.info({ eventType: event.type, performanceId: event.performanceId }, 'pushed to room');
      },
    );
  }
}

import { Controller } from '@nestjs/common';
import { EventPattern, Payload } from '@nestjs/microservices';
import { EVENTS_TOPIC, unpackEnvelope } from '@seatlock/messaging';
import { decodeEvent, publicSeatDeltas } from '@seatlock/seat-map-codec';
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
        // holdId never leaves the backend (checkout capability) -- see publicSeatDeltas.
        const deltas = publicSeatDeltas(event);
        if (deltas.length === 0) return; // rejections: the acting client already sees the REST response
        this.gateway.pushDelta(event.performanceId, deltas);
        this.log.info({ eventType: event.type, performanceId: event.performanceId }, 'pushed to room');
      },
    );
  }
}

import { HoldExpiryTimerSchema, type Envelope } from '@seatlock/contracts';
import { createLogger } from '@seatlock/logging';
import {
  COMMANDS_TOPIC,
  DEV_PARTITION_COUNT,
  partitionForKey,
  unpackPayload,
  type KafkaProducer,
} from '@seatlock/messaging';
import { encodeCommand, keyForCommand } from '@seatlock/seat-map-codec';

const log = createLogger({ service: 'workflow' });

export function createExpireHandler(producer: KafkaProducer): (envelope: Envelope) => Promise<void> {
  return async (envelope) => {
    const timer = unpackPayload(envelope, HoldExpiryTimerSchema);
    const command = {
      type: 'ExpireHold' as const,
      performanceId: timer.performanceId,
      holdId: timer.holdId,
      nowMs: Date.now(),
    };
    const key = keyForCommand(command);
    const packed = encodeCommand(command, { correlationId: envelope.correlationId, causationId: envelope.eventId });
    await producer.send(COMMANDS_TOPIC, key, packed, partitionForKey(key, DEV_PARTITION_COUNT));
    log.info({ performanceId: command.performanceId, holdId: command.holdId }, 'ExpireHold sent');
  };
}

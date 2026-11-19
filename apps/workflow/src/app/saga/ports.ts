// Real SagaPorts: Kafka (saga.v1, commands.v1) + RabbitMQ (payment.* tasks/timers).
import {
  decodeSagaEvent,
  encodeChargeTask,
  encodeRefundTask,
  encodeSagaCommand,
  encodeSagaEvent,
  keyForSagaCommand,
  keyForSagaEvent,
  type SagaCommand,
} from '@seatlock/checkout-codec';
import { getCorrelationContext } from '@seatlock/logging';
import {
  COMMANDS_TOPIC,
  DEV_PARTITION_COUNT,
  SAGA_COMMANDS_TOPIC,
  SAGA_TOPIC,
  partitionForKey,
  replayPartitionToEnd,
  unpackEnvelope,
  type KafkaProducer,
  type topology,
  type WorkQueue,
} from '@seatlock/messaging';
import { encodeCommand, keyForCommand } from '@seatlock/seat-map-codec';
import type { SagaPorts } from './saga-host.js';

export interface SagaPortDeps {
  readonly brokers: string;
  readonly producer: KafkaProducer;
  readonly queue: WorkQueue;
  readonly queues: Pick<ReturnType<typeof topology>['queues'], 'paymentCharge' | 'paymentRefund' | 'paymentTimeout'>;
}

export function createSagaPorts({ brokers, producer, queue, queues }: SagaPortDeps): SagaPorts {
  return {
    async replaySagaLog(partition, onEvent) {
      // replayPartitionToEnd logs-and-skips a throwing handler; a dropped saga fact strands money
      // (checkout-codec CLAUDE.md), so remember the first failure and fail the restore instead.
      let failure: unknown;
      await replayPartitionToEnd({
        brokers,
        topic: SAGA_TOPIC,
        partition,
        fromOffset: 0,
        onMessage: (message) => {
          if (failure !== undefined || !message.value) return;
          try {
            const envelope = unpackEnvelope(message.value);
            const event = decodeSagaEvent(envelope);
            if (event) onEvent(event, { correlationId: envelope.correlationId, causationId: envelope.eventId });
          } catch (err) {
            failure = err;
          }
        },
      });
      if (failure !== undefined) {
        throw new Error(`saga.v1 partition ${partition}: undecodable fact, refusing to restore`, { cause: failure });
      }
    },
    async appendSagaEvents(partition, events, meta) {
      for (const event of events) {
        await producer.send(SAGA_TOPIC, keyForSagaEvent(event), encodeSagaEvent(event, meta), partition);
      }
    },
    publishCharge: (task, meta) => queue.publish(queues.paymentCharge.routingKey, encodeChargeTask(task, meta)),
    publishRefund: (task, meta) => queue.publish(queues.paymentRefund.routingKey, encodeRefundTask(task, meta)),
    armPaymentTimeout: (timeout, delayMs, meta) =>
      queue.publish(queues.paymentTimeout.routingKey, encodeSagaCommand(timeout, meta), { delayMs }),
    async sendConfirmReservation(cmd, meta) {
      const key = keyForCommand(cmd);
      await producer.send(COMMANDS_TOPIC, key, encodeCommand(cmd, meta), partitionForKey(key, DEV_PARTITION_COUNT));
    },
  };
}

/** Produces a saga input to saga-commands.v1 under the caller's correlation context (WorkQueue
 *  handlers run inside one), so PSP results and timeouts stay on the order's causal chain. */
export function createSendSagaCommand(producer: KafkaProducer): (cmd: SagaCommand) => Promise<void> {
  return async (cmd) => {
    const ctx = getCorrelationContext();
    if (!ctx) throw new Error(`sendSagaCommand(${cmd.type}) outside a correlation context`);
    const key = keyForSagaCommand(cmd);
    await producer.send(SAGA_COMMANDS_TOPIC, key, encodeSagaCommand(cmd, ctx), partitionForKey(key, DEV_PARTITION_COUNT));
  };
}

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
  partitionForKey,
  replayPartitionToEnd,
  unpackEnvelope,
  type KafkaProducer,
  type Message,
  type topology,
  type WorkQueue,
} from '@seatlock/messaging';
import { encodeCommand, keyForCommand } from '@seatlock/seat-map-codec';
import type { SagaPorts } from './saga-host.js';

// Decision-group position of a saga.v1 fact (see saga-host.ts header). Kafka headers, so the
// envelope and checkout-codec stay unchanged.
export const GROUP_INDEX_HEADER = 'x-saga-group-index';
export const GROUP_TOTAL_HEADER = 'x-saga-group-total';

/** Reads a non-negative integer header; throws if absent/malformed (a fact without its group
 *  position cannot be folded safely). */
function intHeader(message: Message, name: string): number {
  const entry = message.headers?.find((h) => name in h);
  const raw = entry?.[name];
  const text = raw === undefined ? undefined : raw.toString();
  const n = Number(text);
  if (text === undefined || text === '' || !Number.isInteger(n) || n < 0) {
    throw new Error(`saga fact at offset ${message.offset}: header ${name} missing or invalid (${String(text)})`);
  }
  return n;
}

export interface SagaPortDeps {
  readonly brokers: string;
  /** seatlock.saga.v1, or a run-scoped topic in tests. */
  readonly sagaTopic: string;
  readonly producer: KafkaProducer;
  readonly queue: WorkQueue;
  readonly queues: Pick<ReturnType<typeof topology>['queues'], 'paymentCharge' | 'paymentRefund' | 'paymentTimeout'>;
}

export function createSagaPorts({ brokers, sagaTopic, producer, queue, queues }: SagaPortDeps): SagaPorts {
  return {
    async replaySagaLog(partition, onFact) {
      // replayPartitionToEnd logs-and-skips a throwing handler; a dropped saga fact strands money
      // (checkout-codec CLAUDE.md), so remember the first failure and fail the restore instead.
      let failure: unknown;
      await replayPartitionToEnd({
        brokers,
        topic: sagaTopic,
        partition,
        fromOffset: 0,
        onMessage: (message) => {
          if (failure !== undefined || !message.value) return;
          try {
            const envelope = unpackEnvelope(message.value);
            const event = decodeSagaEvent(envelope);
            if (!event) return; // unknown fact type: forward compat (checkout-codec policy)
            const index = intHeader(message, GROUP_INDEX_HEADER);
            const total = intHeader(message, GROUP_TOTAL_HEADER);
            if (total < 1 || index >= total) throw new Error(`saga fact at offset ${message.offset}: index ${index} / total ${total}`);
            onFact({
              event,
              meta: { correlationId: envelope.correlationId, causationId: envelope.eventId },
              decisionId: envelope.causationId,
              index,
              total,
            });
          } catch (err) {
            failure = err;
          }
        },
      });
      if (failure !== undefined) {
        throw new Error(`${sagaTopic} partition ${partition}: undecodable fact, refusing to restore`, { cause: failure });
      }
    },
    async appendSagaEvents(partition, events, meta) {
      for (const [index, event] of events.entries()) {
        const packed = encodeSagaEvent(event, meta);
        const headers = { ...packed.headers, [GROUP_INDEX_HEADER]: String(index), [GROUP_TOTAL_HEADER]: String(events.length) };
        await producer.send(sagaTopic, keyForSagaEvent(event), { ...packed, headers }, partition);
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

/** Produces a saga input to `topic` (saga-commands.v1) under the caller's correlation context (WorkQueue
 *  handlers run inside one), so PSP results and timeouts stay on the order's causal chain. */
export function createSendSagaCommand(producer: KafkaProducer, topic: string): (cmd: SagaCommand) => Promise<void> {
  return async (cmd) => {
    const ctx = getCorrelationContext();
    if (!ctx) throw new Error(`sendSagaCommand(${cmd.type}) outside a correlation context`);
    const key = keyForSagaCommand(cmd);
    await producer.send(topic, key, encodeSagaCommand(cmd, ctx), partitionForKey(key, DEV_PARTITION_COUNT));
  };
}

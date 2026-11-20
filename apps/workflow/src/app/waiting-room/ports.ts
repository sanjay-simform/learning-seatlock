// WaitingRoomPorts: what the host does to the outside world. Fakes in waiting-room-host.spec.ts,
// real Kafka ones in createWaitingRoomPorts.
import {
  decodeWaitingRoomEvent,
  encodeWaitingRoomCommand,
  encodeWaitingRoomEvent,
  keyForWaitingRoomCommand,
  keyForWaitingRoomEvent,
} from '@seatlock/waiting-room-codec';
import type { WaitingRoomEvent, WaitingRoomInput } from '@seatlock/domain';
import { newId } from '@seatlock/logging';
import { replayPartitionToEnd, unpackEnvelope, type EnvelopeMeta, type KafkaProducer } from '@seatlock/messaging';

export type AdmitTickInput = Extract<WaitingRoomInput, { type: 'AdmitTick' }>;

export interface WaitingRoomPorts {
  /** Delivers the waiting-room topic's `partition` from offset 0 to its current end, in order.
   *  Rejects if any fact is undecodable. */
  replayLog(partition: number, onEvent: (event: WaitingRoomEvent) => void): Promise<void>;
  /** Appends facts to `partition` of the waiting-room topic, in order; resolves once acked. */
  appendEvents(partition: number, events: readonly WaitingRoomEvent[], meta: EnvelopeMeta): Promise<void>;
  /** Produces an AdmitTick to the host's own commands topic, `partition`, under a fresh correlation. */
  sendTick(tick: AdmitTickInput, partition: number): Promise<void>;
}

export interface WaitingRoomPortDeps {
  readonly brokers: string;
  readonly topic: string;
  readonly commandsTopic: string;
  readonly producer: KafkaProducer;
}

export function createWaitingRoomPorts({ brokers, topic, commandsTopic, producer }: WaitingRoomPortDeps): WaitingRoomPorts {
  return {
    async replayLog(partition, onEvent) {
      // replayPartitionToEnd logs-and-skips a throwing handler; a dropped fact would corrupt the
      // queue, so remember the first failure and fail the restore instead.
      let failure: unknown;
      await replayPartitionToEnd({
        brokers,
        topic,
        partition,
        fromOffset: 0,
        onMessage: (message) => {
          if (failure !== undefined || !message.value) return;
          try {
            const event = decodeWaitingRoomEvent(unpackEnvelope(message.value));
            if (event) onEvent(event); // unknown type: forward compat
          } catch (err) {
            failure = err;
          }
        },
      });
      if (failure !== undefined) {
        throw new Error(`${topic} partition ${partition}: undecodable fact, refusing to restore`, { cause: failure });
      }
    },
    async appendEvents(partition, events, meta) {
      for (const event of events) {
        await producer.send(topic, keyForWaitingRoomEvent(event), encodeWaitingRoomEvent(event, meta), partition);
      }
    },
    async sendTick(tick, partition) {
      const key = keyForWaitingRoomCommand(tick);
      const meta = { correlationId: newId(), causationId: newId() };
      await producer.send(commandsTopic, key, encodeWaitingRoomCommand(tick, meta), partition);
    },
  };
}


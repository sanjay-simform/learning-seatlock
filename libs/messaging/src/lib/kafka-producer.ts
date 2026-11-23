// Thin promisified wrapper over confluent-kafka-javascript's HighLevelProducer.
// The only place this project imports the raw client for producing — see
// .claude/rules/architecture.md#invariants (rule 5).

import type { HighLevelProducer as HighLevelProducerType, ProducerGlobalConfig } from '@confluentinc/kafka-javascript';
import { HighLevelProducer } from './confluent-kafka.js';
import type { PackedEnvelope } from './envelope.js';

export class KafkaProducer {
  private readonly producer: HighLevelProducerType;

  constructor(config: ProducerGlobalConfig) {
    this.producer = new HighLevelProducer({ 'message.max.bytes': 8_388_608, ...config }); // match the broker's 8MB (docker-compose); librdkafka default is 1MB
  }

  connect(): Promise<void> {
    return new Promise((resolve, reject) => {
      this.producer.connect(undefined, (err) => (err ? reject(err) : resolve()));
    });
  }

  disconnect(): Promise<void> {
    return new Promise((resolve) => {
      this.producer.disconnect(() => resolve());
    });
  }

  /** Sends a packed envelope to an EXPLICIT partition -- required, not
   *  optional. Never let a client library's built-in partitioner hash the
   *  key: different Kafka client libraries do not agree with each other (or
   *  even with matching "compatibility" options — verified, not assumed; see
   *  messaging.md's gotchas section). Compute the partition yourself with
   *  `partitionForKey(key, DEV_PARTITION_COUNT)` for a fresh command, or reuse
   *  the incoming message's own partition when producing a derived event
   *  (see WriterService — an event must land where its causing command did,
   *  not wherever a hash recomputes to). */
  send(topic: string, key: string, packed: PackedEnvelope, partition: number): Promise<number> {
    return new Promise((resolve, reject) => {
      this.producer.produce(
        topic,
        partition,
        Buffer.from(packed.bytes),
        key,
        Date.now(),
        Object.entries(packed.headers).map(([headerKey, value]) => ({ [headerKey]: value })),
        (err: unknown, offset?: number | null) => (err ? reject(err) : resolve(offset ?? -1)),
      );
    });
  }
}

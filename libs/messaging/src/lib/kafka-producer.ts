// Thin promisified wrapper over confluent-kafka-javascript's HighLevelProducer.
// The only place this project imports the raw client for producing — see
// .claude/rules/architecture.md#invariants (rule 5).

import type { HighLevelProducer as HighLevelProducerType, ProducerGlobalConfig } from '@confluentinc/kafka-javascript';
import { HighLevelProducer } from './confluent-kafka.js';
import type { PackedEnvelope } from './envelope.js';

export class KafkaProducer {
  private readonly producer: HighLevelProducerType;

  constructor(config: ProducerGlobalConfig) {
    this.producer = new HighLevelProducer(config);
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

  /** Sends a packed envelope. `partition: null` lets librdkafka's default
   *  partitioner hash `key` — this is what keeps every message for one
   *  performanceId on the same partition (see messaging.md#topic-naming). */
  send(topic: string, key: string, packed: PackedEnvelope, partition: number | null = null): Promise<number> {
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

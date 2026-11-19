// Live-Kafka check of the real saga ports' decision-group headers: appendSagaEvents tags each fact
// with index/total, replaySagaLog reads them back, and a SagaHost restore over a log holding a
// crash-truncated decision followed by its full re-decision folds only the complete group.
// Isolation: a RUN_ID-scoped saga topic; the queue is never touched (no effects owed by restore
// here except via the stub, which records them).

import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { SagaEvent } from '@seatlock/domain';
import { KafkaProducer, createTopic, deleteTopic, topology, type WorkQueue } from '@seatlock/messaging';
import { createSagaPorts } from '../src/app/saga/ports.js';
import { SagaHost, type SagaFact } from '../src/app/saga/saga-host.js';
import { RUN_ID, brokers } from './test-helpers.js';

const TOPIC = `seatlock.test.saga-ports.${RUN_ID}`;
const ref = { orderId: 'o1', performanceId: `${RUN_ID}-perf` };
const decision: SagaEvent[] = [
  { type: 'CheckoutStarted', ...ref, holdId: 'h1', paymentToken: 'tok_ok', amountCents: 500 },
  { type: 'PaymentRequested', ...ref, attempt: 1 },
];

describe('saga ports: decision-group headers (live Kafka)', () => {
  const producer = new KafkaProducer({ 'bootstrap.servers': brokers() });
  const published: string[] = [];
  const queue = { publish: async (key: string) => void published.push(key) } as unknown as WorkQueue;
  const { queues } = topology(`t-${RUN_ID}.`);

  beforeAll(async () => {
    await createTopic(brokers(), TOPIC, 1);
    await producer.connect();
  });
  afterAll(async () => {
    await producer.disconnect();
    await deleteTopic(brokers(), TOPIC);
  });

  it('round-trips index/total, and restore folds only the complete re-decided group', async () => {
    // First attempt "crashes" after the first fact is durable.
    let sends = 0;
    const crashing = {
      send: (...args: Parameters<KafkaProducer['send']>) =>
        sends++ === 1 ? Promise.reject(new Error('crash mid-append')) : producer.send(...args),
    } as unknown as KafkaProducer;
    const meta = { correlationId: RUN_ID, causationId: 'input-1' };
    await expect(createSagaPorts({ brokers: brokers(), sagaTopic: TOPIC, producer: crashing, queue, queues }).appendSagaEvents(0, decision, meta)).rejects.toThrow('crash');

    const ports = createSagaPorts({ brokers: brokers(), sagaTopic: TOPIC, producer, queue, queues });
    await ports.appendSagaEvents(0, decision, meta); // the redelivered input re-decided

    const facts: SagaFact[] = [];
    await ports.replaySagaLog(0, (f) => facts.push(f));
    expect(facts.map((f) => [f.event.type, f.index, f.total, f.decisionId])).toEqual([
      ['CheckoutStarted', 0, 2, 'input-1'],
      ['CheckoutStarted', 0, 2, 'input-1'],
      ['PaymentRequested', 1, 2, 'input-1'],
    ]);

    const host = new SagaHost(ports, { eventsTopic: 'unused', sagaCommandsTopic: 'unused', paymentTimeoutMs: 10_000 });
    await host.restorePartition(0);
    expect(host.state(0)).toEqual({
      o1: { status: 'PENDING_PAYMENT', performanceId: ref.performanceId, holdId: 'h1', paymentToken: 'tok_ok', amountCents: 500, attempt: 1, chargeObserved: false },
    });
    expect(published).toEqual(['payment.charge', 'payment.timeout']); // owed effects re-emitted once
  }, 30_000);
});

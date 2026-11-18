import { describe, expect, it } from 'vitest';
import { topology } from './work-queue.js';

describe('topology().queues', () => {
  it('declares the payment queues with their DLQ names', () => {
    const { queues } = topology();
    for (const key of ['payment.charge', 'payment.refund', 'payment.timeout']) {
      const q = Object.values(queues).find((s) => s.routingKey === key);
      expect(q, key).toEqual({ name: `q.${key}`, routingKey: key, dlq: `q.dlq.${key}` });
    }
  });
});

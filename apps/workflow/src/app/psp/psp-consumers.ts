import type { Envelope } from '@seatlock/contracts';
import { createLogger } from '@seatlock/logging';
import type { topology, WorkQueue } from '@seatlock/messaging';
import {
  decodeChargeTask,
  decodeRefundTask,
  paymentIdFor,
  refundIdFor,
  type SagaCommand,
} from '@seatlock/checkout-codec';
import type { MockPsp } from './mock-psp.js';

const log = createLogger({ service: 'workflow' });

export interface PspConsumerDeps {
  readonly queue: WorkQueue;
  readonly psp: MockPsp;
  /** Supplied by the saga-commands producer wiring (Task 7). */
  readonly sendSagaCommand: (cmd: SagaCommand) => Promise<void>;
  /** From `topology(WORK_QUEUE_PREFIX).queues`, so test prefixes apply. */
  readonly queues: Pick<ReturnType<typeof topology>['queues'], 'paymentCharge' | 'paymentRefund'>;
}

/** Consumes payment.charge / payment.refund and reports back as saga commands. Queues must already be declared on `queue`. */
export async function startPspConsumers(deps: PspConsumerDeps): Promise<{ stop: () => void }> {
  const { queue, psp, sendSagaCommand, queues: q } = deps;
  // ponytail: delivery counters and slow-result timers are process-local (lost on restart) -- it's a mock.
  const deliveries = new Map<string, number>();
  const slowSeen = new Set<string>(); // pending or already reported: never schedule a second result
  const timers = new Set<NodeJS.Timeout>();
  const nextDelivery = (id: string): number => {
    const n = (deliveries.get(id) ?? 0) + 1;
    deliveries.set(id, n);
    return n;
  };

  await queue.consume(q.paymentCharge, async (envelope: Envelope) => {
    const task = decodeChargeTask(envelope);
    if (!task) throw new Error(`unexpected message type on payment.charge: ${envelope.type}`);
    const paymentId = paymentIdFor(task.orderId);
    if (slowSeen.has(paymentId)) return;
    const out = psp.charge(task, nextDelivery(paymentId));
    if (out.kind === 'silent') return;
    const cmd: SagaCommand = { type: 'PaymentResult', orderId: task.orderId, performanceId: task.performanceId, outcome: out.outcome };
    if (out.delayMs !== undefined) {
      slowSeen.add(paymentId);
      const t = setTimeout(() => {
        timers.delete(t);
        sendSagaCommand(cmd).catch((err: unknown) => log.error({ err, orderId: task.orderId, paymentId }, 'slow PaymentResult send failed'));
      }, out.delayMs);
      t.unref();
      timers.add(t);
      return;
    }
    for (let i = 0; i < out.repeat; i++) await sendSagaCommand(cmd);
  });

  await queue.consume(
    q.paymentRefund,
    async (envelope: Envelope) => {
      const task = decodeRefundTask(envelope);
      if (!task) throw new Error(`unexpected message type on payment.refund: ${envelope.type}`);
      const { outcome } = psp.refund(task, nextDelivery(refundIdFor(task.orderId, task.reason)));
      await sendSagaCommand({
        type: 'RefundResult',
        orderId: task.orderId,
        performanceId: task.performanceId,
        outcome,
        reason: task.reason,
      });
    },
    {
      onDeadLetter: async (envelope) => {
        const task = decodeRefundTask(envelope);
        if (!task) return;
        await sendSagaCommand({
          type: 'RefundGaveUp',
          orderId: task.orderId,
          performanceId: task.performanceId,
          reason: task.reason,
        });
      },
    },
  );

  return {
    stop: () => {
      for (const t of timers) clearTimeout(t);
      timers.clear();
    },
  };
}

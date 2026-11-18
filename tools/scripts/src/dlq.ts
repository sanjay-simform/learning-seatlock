#!/usr/bin/env -S pnpm exec tsx
// Lists RabbitMQ dead letters per work queue, or moves them back to the work exchange.
//   ./x dlq                      -> depth + first 20 per queue
//   ./x dlq requeue <queue-key>  -> requeue all, prints the count
// See .claude/rules/messaging.md#rabbitmq-topology.
import { WorkQueue, topology } from '@seatlock/messaging';

const { queues } = topology();
const byKey = {
  'hold.expire': queues.holdExpire,
  'notify.email': queues.notifyEmail,
  'payment.charge': queues.paymentCharge,
  'payment.refund': queues.paymentRefund,
  'payment.timeout': queues.paymentTimeout,
} as const;
type Key = keyof typeof byKey;

const [sub, arg] = process.argv.slice(2);
if (sub !== undefined && sub !== 'requeue') {
  console.error(`usage: ./x dlq [requeue <${Object.keys(byKey).join('|')}>]`);
  process.exit(2);
}
if (sub === 'requeue' && !(arg !== undefined && Object.hasOwn(byKey, arg))) {
  console.error(`usage: ./x dlq requeue <${Object.keys(byKey).join('|')}>`);
  process.exit(2);
}

const wq = new WorkQueue();
await wq.connect(Object.values(byKey));
try {
  if (sub === 'requeue') {
    console.log(`requeued ${await wq.requeueDlq(byKey[arg as Key])}`);
  } else {
    for (const [key, q] of Object.entries(byKey)) {
      const depth = await wq.dlqDepth(q);
      const msgs = await wq.peekDlq(q, 20);
      console.log(`${key}: ${depth} dead letter(s) (showing up to 20)`);
      for (const m of msgs) {
        // x-last-error: the final handler failure (WorkQueue dead-letters itself, so these
        // carry no x-death); x-death reason: only letters the broker dead-lettered (nack fallback).
        const death = (m.headers['x-death'] as { reason?: string }[] | undefined)?.[0]?.reason;
        const lastError = m.headers['x-last-error'];
        const why = typeof lastError === 'string' ? `lastError=${JSON.stringify(lastError)}` : `reason=${death ?? '?'}`;
        console.log(`  ${m.messageId ?? '-'} retries=${String(m.headers['x-retry-count'] ?? 0)} ${why}`);
      }
    }
  }
} finally {
  await wq.close();
}

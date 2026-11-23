import { describe, expect, it } from 'vitest';
import { encodeSagaCommand, SagaCodecError, type SagaCommand } from '@seatlock/checkout-codec';
import { PaymentResultSchema } from '@seatlock/contracts';
import { create } from '@bufbuild/protobuf';
import type { DomainEvent, SagaEvent } from '@seatlock/domain';
import { packEnvelope, unpackEnvelope, type EnvelopeMeta, type Message, type PackedEnvelope } from '@seatlock/messaging';
import { encodeEvent } from '@seatlock/seat-map-codec';
import { SagaHost, type SagaPorts } from './saga-host.js';
import { createTimeoutHandler, readPaymentTimeoutMs } from './timeout-consumer.js';

const EVENTS = 'events';
const CMDS = 'saga-commands';
const TIMEOUT_MS = 10_000;
const P = 2;
const meta = { correlationId: 'corr', causationId: 'cause' };

type Call = [string, ...unknown[]];

/** A saga.v1 record as the fake log keeps it (meta is derived at replay time). */
interface Logged {
  readonly event: SagaEvent;
  readonly decisionId: string;
  readonly index: number;
  readonly total: number;
}

/** Complete decision groups, as a healthy writer would have appended them. */
function decisions(...groups: (readonly SagaEvent[])[]): Logged[] {
  return groups.flatMap((g, d) => g.map((event, index) => ({ event, decisionId: `d${d}`, index, total: g.length })));
}

/** `crashAfterFacts`: the append "crashes" (rejects) once that many facts of a decision are durable. */
function fakePorts(log: Logged[] = [], failOn?: string, crashAfterFacts?: number) {
  const calls: Call[] = [];
  const record = (name: string, ...args: unknown[]) => {
    calls.push([name, ...args]);
    if (name === failOn) return Promise.reject(new Error(`${name} failed`));
    return Promise.resolve();
  };
  const ports: SagaPorts = {
    replaySagaLog: async (_p, onFact) => {
      log.forEach((f, i) => onFact({ ...f, meta: { correlationId: `c-${f.event.orderId}`, causationId: `f${i}` } }));
    },
    appendSagaEvents: (p, events, m) => {
      // A durable append, fact by fact: survives into the next restore.
      for (const [index, event] of events.entries()) {
        if (index === crashAfterFacts) return Promise.reject(new Error('crash mid-append'));
        log.push({ event, decisionId: m.causationId, index, total: events.length });
      }
      return record('append', p, events, m);
    },
    publishCharge: (t, m) => record('charge', t, m),
    publishRefund: (t, m) => record('refund', t, m),
    armPaymentTimeout: (t, d, m) => record('timeout', t, d, m),
    // nowMs is the host's clock: dropped so specs can toEqual the rest.
    sendConfirmReservation: ({ type, performanceId, holdId }, m) => record('confirm', { type, performanceId, holdId }, m),
  };
  return { ports, calls, log };
}

function hostWith(ports: SagaPorts) {
  return new SagaHost(ports, { eventsTopic: EVENTS, sagaCommandsTopic: CMDS, paymentTimeoutMs: TIMEOUT_MS });
}

const asMessage = (topic: string, packed: PackedEnvelope, partition = P) =>
  ({ topic, partition, offset: 0, value: Buffer.from(packed.bytes) }) as unknown as Message;
const cmdMsg = (c: SagaCommand) => asMessage(CMDS, encodeSagaCommand(c, meta));
const seatMsg = (e: DomainEvent) => asMessage(EVENTS, encodeEvent(e, meta));
const eventIdOf = (m: Message) => unpackEnvelope(m.value as Buffer).eventId;

const start: SagaCommand = { type: 'StartCheckout', orderId: 'o1', performanceId: 'perf', holdId: 'h1', paymentToken: 'tok_ok', amountCents: 500 };
const started: SagaEvent[] = [
  { type: 'CheckoutStarted', orderId: 'o1', performanceId: 'perf', holdId: 'h1', paymentToken: 'tok_ok', amountCents: 500 },
  { type: 'PaymentRequested', orderId: 'o1', performanceId: 'perf', attempt: 1 },
];
const paid: SagaEvent[] = [
  ...started,
  { type: 'PaymentSucceeded', orderId: 'o1', performanceId: 'perf' },
  { type: 'ConfirmRequested', orderId: 'o1', performanceId: 'perf', holdId: 'h1' },
];
const chargeEffects = (m: EnvelopeMeta): Call[] => [
  ['charge', { orderId: 'o1', performanceId: 'perf', paymentToken: 'tok_ok', amountCents: 500 }, m],
  ['timeout', { type: 'PaymentTimeoutElapsed', orderId: 'o1', performanceId: 'perf', attempt: 1 }, TIMEOUT_MS, m],
];

describe('SagaHost', () => {
  it('restore folds the replayed log and re-emits exactly the pending effects', async () => {
    const { ports, calls } = fakePorts(
      decisions(started, [
        { type: 'CheckoutStarted', orderId: 'o2', performanceId: 'perf', holdId: 'h2', paymentToken: 't', amountCents: 1 },
        { type: 'PaymentRequested', orderId: 'o2', performanceId: 'perf', attempt: 1 },
      ], [
        { type: 'PaymentFailed', orderId: 'o2', performanceId: 'perf', reason: 'DECLINED' },
        { type: 'OrderFailed', orderId: 'o2', performanceId: 'perf', reason: 'DECLINED' },
      ]),
    );
    const host = hostWith(ports);
    await host.restorePartition(P);
    // o1 owes its charge + timer on its own chain (latest fact = f1); terminal o2 owes nothing.
    expect(calls).toEqual(chargeEffects({ correlationId: 'c-o1', causationId: 'f1' }));
    expect(host.status()).toEqual({ readyPartitions: [P], orders: { PENDING_PAYMENT: 1, PAYMENT_FAILED: 1 } });
  });

  it('happy path: StartCheckout appends facts first, then Charge + Timeout', async () => {
    const { ports, calls } = fakePorts();
    const host = hostWith(ports);
    await host.restorePartition(P);
    const m = cmdMsg(start);
    await host.handleMessage(m);
    const triggered = { correlationId: 'corr', causationId: eventIdOf(m) };
    expect(calls).toEqual([['append', P, started, triggered], ...chargeEffects(triggered)]);
  });

  it('PaymentResult SUCCEEDED -> ConfirmReservation; ReservationConfirmed seat fact -> OrderConfirmed', async () => {
    const { ports, calls } = fakePorts(decisions(started));
    const host = hostWith(ports);
    await host.restorePartition(P);
    calls.length = 0;
    const m = cmdMsg({ type: 'PaymentResult', orderId: 'o1', performanceId: 'perf', outcome: 'SUCCEEDED' });
    await host.handleMessage(m);
    const triggered = { correlationId: 'corr', causationId: eventIdOf(m) };
    expect(calls).toEqual([
      ['append', P, paid.slice(2), triggered],
      ['confirm', { type: 'ConfirmReservation', performanceId: 'perf', holdId: 'h1' }, triggered],
    ]);

    calls.length = 0;
    await host.handleMessage(seatMsg({ type: 'ReservationConfirmed', performanceId: 'perf', seatIds: ['A-1'], holdId: 'h1' }));
    expect(calls.map((c) => [c[0], c[2]])).toEqual([['append', [{ type: 'OrderConfirmed', orderId: 'o1', performanceId: 'perf', seatIds: ['A-1'] }]]]);
    expect(host.status().orders).toEqual({ CONFIRMED: 1 });
  });

  it('decline path: facts only, no effects', async () => {
    const { ports, calls } = fakePorts(decisions(started));
    const host = hostWith(ports);
    await host.restorePartition(P);
    calls.length = 0;
    await host.handleMessage(cmdMsg({ type: 'PaymentResult', orderId: 'o1', performanceId: 'perf', outcome: 'DECLINED' }));
    expect(calls.map((c) => [c[0], c[2]])).toEqual([
      [
        'append',
        [
          { type: 'PaymentFailed', orderId: 'o1', performanceId: 'perf', reason: 'DECLINED' },
          { type: 'OrderFailed', orderId: 'o1', performanceId: 'perf', reason: 'DECLINED' },
        ],
      ],
    ]);
  });

  it('maps each saga seat fact (HoldConfirmRejected / PerformanceCancelled -> Refund; HoldExpired -> nothing)', async () => {
    const run = async (fact: DomainEvent) => {
      const { ports, calls } = fakePorts(decisions(started, paid.slice(2)));
      const host = hostWith(ports);
      await host.restorePartition(P);
      calls.length = 0;
      await host.handleMessage(seatMsg(fact));
      return calls.map((c) => [c[0], c[1 + (c[0] === 'append' ? 1 : 0)]]);
    };
    expect(await run({ type: 'HoldConfirmRejected', performanceId: 'perf', holdId: 'h1', reason: 'HOLD_NOT_FOUND' })).toEqual([
      ['append', [{ type: 'RefundRequested', orderId: 'o1', performanceId: 'perf', reason: 'HOLD_LOST' }]],
      ['refund', { orderId: 'o1', performanceId: 'perf', reason: 'HOLD_LOST' }],
    ]);
    expect(await run({ type: 'PerformanceCancelled', performanceId: 'perf', seatIds: ['A-1'] })).toEqual([
      ['append', [{ type: 'RefundRequested', orderId: 'o1', performanceId: 'perf', reason: 'PERFORMANCE_CANCELLED' }]],
      ['refund', { orderId: 'o1', performanceId: 'perf', reason: 'PERFORMANCE_CANCELLED' }],
    ]);
    expect(await run({ type: 'HoldExpired', performanceId: 'perf', seatIds: ['A-1'], holdId: 'h1' })).toEqual([]);
    // Not a saga input at all.
    expect(await run({ type: 'SeatsHeld', performanceId: 'perf', seatIds: ['A-1'], holdId: 'h9', heldAtMs: 1 })).toEqual([]);
  });

  it('duplicate input: no append, no effect', async () => {
    const { ports, calls } = fakePorts();
    const host = hostWith(ports);
    await host.restorePartition(P);
    await host.handleMessage(cmdMsg(start));
    calls.length = 0;
    await host.handleMessage(cmdMsg(start));
    expect(calls).toEqual([]);
  });

  it('effect failure after append rethrows; the restart re-emits that same effect', async () => {
    const { ports, calls, log } = fakePorts([], 'charge');
    const host = hostWith(ports);
    await host.restorePartition(P);
    await expect(host.handleMessage(cmdMsg(start))).rejects.toThrow('charge failed');
    expect(calls.map((c) => c[0])).toEqual(['append', 'charge']); // appended before the effect; timer never armed

    const restarted = fakePorts(log); // the appended facts are durable
    await hostWith(restarted.ports).restorePartition(P);
    expect(restarted.calls).toEqual(chargeEffects({ correlationId: 'c-o1', causationId: 'f1' }));
  });

  it('append failure: nothing performed, state unchanged', async () => {
    const { ports, calls } = fakePorts([], 'append');
    const host = hostWith(ports);
    await host.restorePartition(P);
    await expect(host.handleMessage(cmdMsg(start))).rejects.toThrow('append failed');
    expect(calls.map((c) => c[0])).toEqual(['append']);
    expect(host.status().orders).toEqual({});
  });

  it('SagaCodecError propagates (never skipped)', async () => {
    const { ports } = fakePorts();
    const host = hostWith(ports);
    await host.restorePartition(P);
    const bad = packEnvelope(PaymentResultSchema, create(PaymentResultSchema, { orderId: 'o1', performanceId: 'perf', outcome: '' }), meta);
    await expect(host.handleMessage(asMessage(CMDS, bad))).rejects.toBeInstanceOf(SagaCodecError);
  });

  it('a message for a partition that is not restored (or was revoked) throws', async () => {
    const { ports } = fakePorts();
    const host = hostWith(ports);
    await expect(host.handleMessage(cmdMsg(start))).rejects.toThrow('not restored');
    await host.restorePartition(P);
    host.onPartitionsRevoked([P]);
    await expect(host.handleMessage(cmdMsg(start))).rejects.toThrow('not restored');
    expect(host.status().readyPartitions).toEqual([]);
  });
});

describe('SagaHost decision atomicity (crash between facts of one decision)', () => {
  /** End state with no crash vs. crash after the first fact + restart + redelivery of the SAME input. */
  async function compare(seed: Logged[], input: Message) {
    const clean = fakePorts([...seed]);
    const cleanHost = hostWith(clean.ports);
    await cleanHost.restorePartition(P);
    clean.calls.length = 0; // compare only what the input itself causes
    await cleanHost.handleMessage(input);

    const crashed = fakePorts([...seed], undefined, 1);
    const crashedHost = hostWith(crashed.ports);
    await crashedHost.restorePartition(P);
    await expect(crashedHost.handleMessage(input)).rejects.toThrow('crash mid-append');
    expect(crashed.log).toHaveLength(seed.length + 1); // half the decision is durable

    const restarted = fakePorts(crashed.log);
    const restartedHost = hostWith(restarted.ports);
    await restartedHost.restorePartition(P);
    const afterRestore = restartedHost.state(P);
    const reEmitted = [...restarted.calls];
    restarted.calls.length = 0;
    await restartedHost.handleMessage(input); // redelivery: offset was never committed
    expect(restartedHost.state(P)).toEqual(cleanHost.state(P));
    expect(restarted.calls).toEqual(clean.calls);

    // The log now holds the partial group AND the full re-decided one; a fresh restore folds only the latter.
    const again = hostWith(fakePorts(crashed.log).ports);
    await again.restorePartition(P);
    expect(again.state(P)).toEqual(cleanHost.state(P));
    return { afterRestore, reEmitted, cleanCalls: clean.calls };
  }

  it('(i) CheckoutStarted durable, PaymentRequested not: the order does not exist after restore, redelivery recreates it', async () => {
    const m = cmdMsg(start);
    const { afterRestore, reEmitted, cleanCalls } = await compare([], m);
    expect(afterRestore).toEqual({}); // not PENDING_PAYMENT@attempt 0 (stuck forever)
    expect(reEmitted).toEqual([]);
    expect(cleanCalls.map((c) => c[0])).toEqual(['append', 'charge', 'timeout']);
  });

  it('(ii) late success: PaymentSucceeded durable, RefundRequested(LATE_PAYMENT) not: never PAID/Confirm, refunds LATE_PAYMENT', async () => {
    const ref = { orderId: 'o1', performanceId: 'perf' };
    const seed = decisions(
      started,
      [{ type: 'PaymentRequested', ...ref, attempt: 2 }],
      [{ type: 'PaymentRequested', ...ref, attempt: 3 }],
      [{ type: 'PaymentUnknown', ...ref }, { type: 'RefundRequested', ...ref, reason: 'PAYMENT_UNKNOWN' }],
    );
    const m = cmdMsg({ type: 'PaymentResult', ...ref, outcome: 'SUCCEEDED' });
    const { afterRestore, reEmitted, cleanCalls } = await compare(seed, m);
    expect(afterRestore?.['o1']).toMatchObject({ status: 'REFUNDING', refundReason: 'PAYMENT_UNKNOWN', chargeObserved: false });
    expect(reEmitted.map((c) => [c[0], c[1]])).toEqual([['refund', { ...ref, reason: 'PAYMENT_UNKNOWN' }]]);
    expect(cleanCalls.map((c) => [c[0], c[0] === 'append' ? c[2] : c[1]])).toEqual([
      ['append', [{ type: 'PaymentSucceeded', ...ref }, { type: 'RefundRequested', ...ref, reason: 'LATE_PAYMENT' }]],
      ['refund', { ...ref, reason: 'LATE_PAYMENT' }],
    ]);
  });

  it('a partial group for performance X followed by complete groups for Y: only Y is folded', async () => {
    const x = { type: 'CheckoutStarted' as const, orderId: 'ox', performanceId: 'X', holdId: 'hx', paymentToken: 't', amountCents: 1 };
    const y: SagaEvent[] = [
      { type: 'CheckoutStarted', orderId: 'oy', performanceId: 'Y', holdId: 'hy', paymentToken: 't', amountCents: 1 },
      { type: 'PaymentRequested', orderId: 'oy', performanceId: 'Y', attempt: 1 },
    ];
    const log: Logged[] = [{ event: x, decisionId: 'dx', index: 0, total: 2 }, ...decisions(y).map((f) => ({ ...f, decisionId: 'dy' }))];
    const host = hostWith(fakePorts(log).ports);
    await host.restorePartition(P);
    expect(Object.keys(host.state(P) ?? {})).toEqual(['oy']);
  });

  it('drops an orphan fact (e.g. a retried duplicate of a completed group tail)', async () => {
    const log = decisions(started);
    const tail = log[1];
    if (!tail) throw new Error('fixture');
    const host = hostWith(fakePorts([...log, tail]).ports);
    await host.restorePartition(P);
    expect(host.state(P)?.['o1']).toMatchObject({ status: 'PENDING_PAYMENT', attempt: 1 });
  });
});

describe('timeout consumer', () => {
  it('forwards PaymentTimeoutElapsed; rejects anything else', async () => {
    const sent: SagaCommand[] = [];
    const handler = createTimeoutHandler(async (c) => void sent.push(c));
    const timeout: SagaCommand = { type: 'PaymentTimeoutElapsed', orderId: 'o1', performanceId: 'perf', attempt: 2 };
    await handler(unpackEnvelope(encodeSagaCommand(timeout, meta).bytes));
    expect(sent).toEqual([timeout]);
    await expect(handler(unpackEnvelope(encodeSagaCommand(start, meta).bytes))).rejects.toThrow('unexpected message type');
  });

  it('PAYMENT_TIMEOUT_MS: default 10000, bounds 100..600000', () => {
    expect(readPaymentTimeoutMs('10000')).toBe(10_000);
    expect(readPaymentTimeoutMs('100')).toBe(100);
    for (const bad of ['99', '600001', '1.5', 'abc', '']) expect(() => readPaymentTimeoutMs(bad)).toThrow();
  });
});

// Live-RabbitMQ integration spec (needs `./x up queues` / compose `queues` profile).
// Every test declares its own prefix-scoped topology and drops it in afterEach.

import { randomUUID } from 'node:crypto';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { create } from '@bufbuild/protobuf';
import { NotifyEmailSchema } from '@seatlock/contracts';
import { getCorrelationContext, type CorrelationContext } from '@seatlock/logging';
import { packEnvelope } from './envelope.js';
import { WorkQueue, topology } from './work-queue.js';

const meta = { correlationId: 'c', causationId: 'c' };
const task = () =>
  packEnvelope(
    NotifyEmailSchema,
    create(NotifyEmailSchema, { kind: 'HOLD_PLACED', performanceId: 'p', holdId: 'h' }),
    meta,
  );

async function waitFor<T>(
  fn: () => T | undefined | Promise<T | undefined>,
  timeoutMs = 10_000,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const v = await fn();
    if (v !== undefined) return v;
    if (Date.now() > deadline) throw new Error('waitFor timed out');
    await new Promise((r) => setTimeout(r, 50));
  }
}

describe('WorkQueue (live RabbitMQ)', () => {
  const opened: WorkQueue[] = [];
  const open = async () => {
    const prefix = `t-${process.env['TEST_RUN_ID'] ?? 'local'}-${randomUUID().slice(0, 6)}.`;
    const wq = new WorkQueue({ prefix, retryDelaysMs: [50, 50, 50] });
    const t = topology(prefix);
    await wq.connect([t.queues.notifyEmail]);
    opened.push(wq);
    return { wq, t };
  };
  afterEach(async () => {
    await Promise.all(opened.splice(0).map((w) => w.destroyTopologyAndClose()));
  });

  it('connect() is idempotent: re-declaring identical topology does not error', async () => {
    const { t } = await open();
    const again = new WorkQueue({ prefix: t.work.slice(0, -'seatlock.work'.length) });
    await again.connect([t.queues.notifyEmail]);
    await again.close();
  });

  it('delivers a delayed message once, not before the delay', async () => {
    const { wq, t } = await open();
    const seen: number[] = [];
    const start = Date.now();
    await wq.consume(t.queues.notifyEmail, async () => {
      seen.push(Date.now() - start);
    });
    await wq.publish(t.queues.notifyEmail.routingKey, task(), { delayMs: 500 });
    await waitFor(() => (seen.length > 0 ? true : undefined));
    // Proving absence of a duplicate needs a bounded settle window (2x the delay); not a
    // wait for an effect, which is polled above.
    await waitFor(() => (Date.now() - start > 1_000 ? true : undefined));
    expect(seen).toHaveLength(1);
    expect(seen[0]).toBeGreaterThanOrEqual(450);
  });

  it('retries with x-retry-count then dead-letters; later messages still flow', async () => {
    const { wq, t } = await open();
    const counts: number[] = [];
    let ok = 0;
    const lastErrors: unknown[] = [];
    await wq.consume(t.queues.notifyEmail, async (_env, raw) => {
      const rc = Number(raw.properties.headers?.['x-retry-count'] ?? 0);
      if (raw.properties.messageId === 'poison') {
        counts.push(rc);
        lastErrors.push(raw.properties.headers?.['x-last-error']);
        throw new Error(`boom ${rc}`);
      }
      ok++;
    });
    await wq.publish(t.queues.notifyEmail.routingKey, task(), { messageId: 'poison' });
    await waitFor(() => (counts.length === 4 ? true : undefined)); // 1 initial + 3 retries
    expect(counts).toEqual([0, 1, 2, 3]);
    const dead = await waitFor(async () => {
      const m = await wq.peekDlq(t.queues.notifyEmail, 10);
      return m.length === 1 ? m : undefined;
    });
    expect(dead[0]?.messageId).toBe('poison');
    expect(dead[0]?.headers['x-retry-count']).toBe(3);
    // Each retry carries the previous attempt's failure; the dead letter carries the
    // exhausted (last) attempt's, which a plain nack could not record.
    expect(lastErrors).toEqual([undefined, 'boom 0', 'boom 1', 'boom 2']);
    expect(dead[0]?.headers['x-last-error']).toBe('boom 3');
    expect(await wq.dlqDepth(t.queues.notifyEmail)).toBe(1);
    await wq.publish(t.queues.notifyEmail.routingKey, task());
    await waitFor(() => (ok === 1 ? true : undefined));
  });

  it('calls onDeadLetter once, after the final failure, with the envelope and x-last-error', async () => {
    const { wq, t } = await open();
    const hooked: { eventId: string; lastError: string }[] = [];
    await wq.consume(
      t.queues.notifyEmail,
      async () => {
        throw new Error('always');
      },
      {
        onDeadLetter: async (env, lastError) => {
          hooked.push({ eventId: env.eventId, lastError });
        },
      },
    );
    const packed = task();
    await wq.publish(t.queues.notifyEmail.routingKey, packed);
    await waitFor(() => (hooked.length > 0 ? true : undefined));
    expect(hooked).toEqual([{ eventId: packed.eventId, lastError: 'always' }]);
    expect(await wq.dlqDepth(t.queues.notifyEmail)).toBe(1);
  });

  it('retries a failing onDeadLetter hook: fails twice then succeeds -> 3 calls', async () => {
    const { wq, t } = await open();
    let calls = 0;
    await wq.consume(
      t.queues.notifyEmail,
      async () => {
        throw new Error('always');
      },
      {
        onDeadLetter: async () => {
          if (++calls < 3) throw new Error('hook down');
        },
      },
    );
    await wq.publish(t.queues.notifyEmail.routingKey, task());
    await waitFor(() => (calls === 3 ? true : undefined));
    await waitFor(async () => ((await wq.dlqDepth(t.queues.notifyEmail)) === 1 ? true : undefined));
    expect(calls).toBe(3);
  });

  it('gives up on an always-failing hook after 3 attempts; message acked, stays in the DLQ', async () => {
    const { wq, t } = await open();
    let calls = 0;
    await wq.consume(
      t.queues.notifyEmail,
      async () => {
        throw new Error('always');
      },
      {
        onDeadLetter: async () => {
          calls++;
          throw new Error('hook down');
        },
      },
    );
    await wq.publish(t.queues.notifyEmail.routingKey, task());
    await waitFor(() => (calls === 3 ? true : undefined));
    // Bounded settle window to prove no 4th attempt / redelivery (absence, not an effect).
    await new Promise((r) => setTimeout(r, 800));
    expect(calls).toBe(3);
    expect(await wq.dlqDepth(t.queues.notifyEmail)).toBe(1);
  });

  it('runs the handler inside the envelope correlation context', async () => {
    const { wq, t } = await open();
    const seen: (CorrelationContext | undefined)[] = [];
    await wq.consume(t.queues.notifyEmail, async () => {
      seen.push(getCorrelationContext());
    });
    const packed = packEnvelope(
      NotifyEmailSchema,
      create(NotifyEmailSchema, { kind: 'HOLD_PLACED', performanceId: 'p', holdId: 'h' }),
      { correlationId: 'corr-1', causationId: 'cause-1' },
    );
    await wq.publish(t.queues.notifyEmail.routingKey, packed);
    await waitFor(() => (seen.length === 1 ? true : undefined));
    expect(seen[0]).toEqual({ correlationId: 'corr-1', causationId: packed.eventId });
  });

  it('garbage bytes end up in the DLQ without wedging the consumer', async () => {
    const { wq, t } = await open();
    let ok = 0;
    await wq.consume(t.queues.notifyEmail, async () => {
      ok++;
    });
    await wq.publishRaw(t.queues.notifyEmail.routingKey, Buffer.from([1, 2, 3, 255, 255]));
    const dead = await waitFor(async () => {
      const m = await wq.peekDlq(t.queues.notifyEmail, 10);
      return m.length === 1 ? m : undefined;
    });
    expect(dead).toHaveLength(1);
    expect(dead[0]?.headers['x-last-error']).toEqual(expect.any(String));
    expect(ok).toBe(0);
    await wq.publish(t.queues.notifyEmail.routingKey, task());
    await waitFor(() => (ok === 1 ? true : undefined));
  });

  it('a server-closed publish channel is fatal (no hot nack/requeue loop)', async () => {
    const prefix = `t-${process.env['TEST_RUN_ID'] ?? 'local'}-${randomUUID().slice(0, 6)}.`;
    const t = topology(prefix);
    const wq = new WorkQueue({ prefix });
    await wq.connect([t.queues.notifyEmail]);
    // Drop the topology from another connection: wq's next publish hits 404 on the
    // missing exchange, which closes its publish channel server-side.
    const dropper = new WorkQueue({ prefix });
    await dropper.connect([t.queues.notifyEmail]);
    await dropper.destroyTopologyAndClose();
    const exit = vi.spyOn(process, 'exit').mockImplementation(() => undefined as never);
    try {
      await expect(wq.publish(t.queues.notifyEmail.routingKey, task())).rejects.toThrow();
      await waitFor(() => (exit.mock.calls.length > 0 ? true : undefined));
      expect(exit).toHaveBeenCalledWith(1);
    } finally {
      exit.mockRestore();
      await wq.close(); // topology already deleted by `dropper`
    }
  });

  it('peekDlq does not remove; requeueDlq moves dead letters back to the work queue', async () => {
    const { wq, t } = await open();
    let fail = true;
    let delivered = 0;
    await wq.consume(t.queues.notifyEmail, async () => {
      if (fail) throw new Error('x');
      delivered++;
    });
    await wq.publish(t.queues.notifyEmail.routingKey, task(), { messageId: 'm1' });
    await waitFor(async () =>
      (await wq.peekDlq(t.queues.notifyEmail, 10)).length === 1 ? true : undefined,
    );
    expect(await wq.peekDlq(t.queues.notifyEmail, 10)).toHaveLength(1);
    fail = false;
    expect(await wq.requeueDlq(t.queues.notifyEmail)).toBe(1);
    await waitFor(() => (delivered === 1 ? true : undefined));
    expect(await wq.peekDlq(t.queues.notifyEmail, 10)).toHaveLength(0);
  });
});

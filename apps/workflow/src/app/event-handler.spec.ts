import { describe, expect, it, vi } from 'vitest';
import { unpackEnvelope, type Message, type WorkQueue } from '@seatlock/messaging';
import { encodeEvent } from '@seatlock/seat-map-codec';
import type { DomainEvent } from '@seatlock/domain';
import { createEventHandler } from './event-handler.js';
import { stats } from './stats.js';

const meta = { correlationId: 'c', causationId: 'c' };
const msg = (e: DomainEvent) => ({ value: Buffer.from(encodeEvent(e, meta).bytes), offset: 1, partition: 0 }) as unknown as Message;

function setup() {
  const publish = vi.fn().mockResolvedValue(undefined);
  const handler = createEventHandler({ publish } as unknown as WorkQueue);
  return { publish, handler };
}

describe('event handler', () => {
  it('arms a timer and notifies on SeatsHeld with expiry', async () => {
    stats.timersArmed = 0;
    const { publish, handler } = setup();
    await handler(msg({ type: 'SeatsHeld', performanceId: 'p', seatIds: ['A-1'], holdId: 'h', heldAtMs: 1, expiresAtMs: Date.now() + 5000 }));
    expect(publish.mock.calls.map((c) => c[0])).toEqual(['hold.expire', 'notify.email']);
    expect(publish.mock.calls[0]?.[2].delayMs).toBeGreaterThan(5000);
    expect(stats.timersArmed).toBe(1);
  });
  it('only notifies on SeatsHeld without expiry', async () => {
    const { publish, handler } = setup();
    await handler(msg({ type: 'SeatsHeld', performanceId: 'p', seatIds: ['A-1'], holdId: 'h', heldAtMs: 1 }));
    expect(publish.mock.calls.map((c) => c[0])).toEqual(['notify.email']);
  });
  it('notifies HOLD_EXPIRED on HoldExpired', async () => {
    const { publish, handler } = setup();
    await handler(msg({ type: 'HoldExpired', performanceId: 'p', seatIds: ['A-1'], holdId: 'h' }));
    expect(publish).toHaveBeenCalledTimes(1);
    const env = unpackEnvelope(publish.mock.calls[0]?.[1].bytes);
    expect(env.type).toBe('seatlock.v1.NotifyEmail');
  });
  it('warns on a NOT_YET_EXPIRED rejection (stuck-hold signature) and publishes nothing', async () => {
    const { publish, handler } = setup();
    await handler(msg({ type: 'HoldExpireRejected', performanceId: 'p', holdId: 'h', reason: 'NOT_YET_EXPIRED' }));
    expect(publish).not.toHaveBeenCalled();
  });
  it('ignores everything else', async () => {
    const { publish, handler } = setup();
    await handler(msg({ type: 'HoldExpireRejected', performanceId: 'p', holdId: 'h', reason: 'HOLD_NOT_FOUND' }));
    await handler(msg({ type: 'SeatsHeldRejected', performanceId: 'p', seatIds: ['A-1'], holdId: 'h', reason: 'SEAT_UNKNOWN' }));
    expect(publish).not.toHaveBeenCalled();
  });
});

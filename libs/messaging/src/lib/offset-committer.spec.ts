import { describe, expect, it, vi } from 'vitest';
import type { Message } from '@confluentinc/kafka-javascript';
import { OffsetCommitter } from './offset-committer.js';

const msg = (partition: number, offset: number): Message => ({ topic: 't', partition, offset, value: Buffer.from(''), size: 0 });

function fakeConsumer() {
  const calls: { sync: boolean; offsets: { topic: string; partition: number; offset: number }[] }[] = [];
  return {
    calls,
    commit: (offsets: { topic: string; partition: number; offset: number }[]) => void calls.push({ sync: false, offsets }),
    commitSync: (offsets: { topic: string; partition: number; offset: number }[]) => void calls.push({ sync: true, offsets }),
  };
}

describe('OffsetCommitter', () => {
  it('coalesces many handled messages into one commit of the latest offset per partition', async () => {
    const consumer = fakeConsumer();
    const committer = new OffsetCommitter(consumer, 'test');
    for (let i = 0; i < 100; i++) committer.mark(msg(0, i));
    committer.mark(msg(1, 7));
    expect(consumer.calls).toEqual([]); // nothing per message
    await vi.waitFor(() => expect(consumer.calls.length).toBe(1));
    expect(consumer.calls[0]?.sync).toBe(false);
    expect(consumer.calls[0]?.offsets).toEqual([
      { topic: 't', partition: 0, offset: 100 }, // next offset to read
      { topic: 't', partition: 1, offset: 8 },
    ]);
  });

  it('flush(true) commits synchronously and cancels the timer; an empty flush does nothing', async () => {
    const consumer = fakeConsumer();
    const committer = new OffsetCommitter(consumer, 'test');
    committer.flush(true);
    expect(consumer.calls).toEqual([]);
    committer.mark(msg(0, 4));
    committer.flush(true);
    expect(consumer.calls).toEqual([{ sync: true, offsets: [{ topic: 't', partition: 0, offset: 5 }] }]);
    await new Promise((r) => setTimeout(r, 300));
    expect(consumer.calls.length).toBe(1); // the pending timer did not commit again
  });

  it('a throwing commit is logged, not thrown, and does not poison later commits', () => {
    const calls: unknown[] = [];
    let fail = true;
    const consumer = {
      commit: () => undefined,
      commitSync: (o: unknown) => {
        if (fail) throw new Error('boom');
        calls.push(o);
      },
    };
    const err = vi.spyOn(console, 'error').mockImplementation(() => undefined);
    const committer = new OffsetCommitter(consumer, 'test');
    committer.mark(msg(0, 1));
    expect(() => committer.flush(true)).not.toThrow();
    expect(err).toHaveBeenCalled();
    fail = false;
    committer.mark(msg(0, 2));
    committer.flush(true);
    expect(calls).toEqual([[{ topic: 't', partition: 0, offset: 3 }]]);
    err.mockRestore();
  });
});

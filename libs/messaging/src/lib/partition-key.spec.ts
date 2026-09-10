import { describe, expect, it } from 'vitest';
import { partitionForKey } from './partition-key.js';

describe('partitionForKey', () => {
  it('is deterministic -- the entire point of owning this ourselves', () => {
    const a = partitionForKey('perf-123', 6);
    const b = partitionForKey('perf-123', 6);
    expect(a).toBe(b);
  });

  it('stays within [0, partitionCount)', () => {
    for (const key of ['a', 'perf-1', 'a-very-long-performance-id-string', '']) {
      const p = partitionForKey(key, 6);
      expect(p).toBeGreaterThanOrEqual(0);
      expect(p).toBeLessThan(6);
    }
  });

  it('distributes 1000 distinct keys reasonably evenly across 6 partitions', () => {
    const counts = new Array(6).fill(0);
    for (let i = 0; i < 1000; i++) {
      counts[partitionForKey(`perf-${i}`, 6)]++;
    }
    // Not a strict uniformity requirement -- just proves it isn't degenerate
    // (e.g. everything landing on partition 0).
    for (const count of counts) {
      expect(count).toBeGreaterThan(50);
    }
  });
});

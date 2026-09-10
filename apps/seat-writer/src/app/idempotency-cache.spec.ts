import { describe, expect, it } from 'vitest';
import { IdempotencyCache } from './idempotency-cache.js';

describe('IdempotencyCache', () => {
  it('has() is false before record(), true after', () => {
    const cache = new IdempotencyCache(10);
    expect(cache.has('k1')).toBe(false);
    cache.record('k1');
    expect(cache.has('k1')).toBe(true);
  });

  it('evicts the oldest key once over capacity', () => {
    const cache = new IdempotencyCache(3);
    cache.record('a');
    cache.record('b');
    cache.record('c');
    cache.record('d'); // evicts 'a'
    expect(cache.has('a')).toBe(false);
    expect(cache.has('b')).toBe(true);
    expect(cache.has('d')).toBe(true);
  });

  it('serialize/restore round-trips key order', () => {
    const cache = new IdempotencyCache(10);
    cache.record('a');
    cache.record('b');
    const restored = new IdempotencyCache(10);
    restored.restore(cache.serialize());
    expect(restored.has('a')).toBe(true);
    expect(restored.has('b')).toBe(true);
    expect(restored.serialize()).toEqual(['a', 'b']);
  });
});

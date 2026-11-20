import { describe, expect, it } from 'vitest';
import { eventMeta, formatMoney, tierOf, totalCents } from '@/lib/catalog';

describe('catalog', () => {
  it('eventMeta is deterministic per id and differs across ids', () => {
    expect(eventMeta('perf-a')).toEqual(eventMeta('perf-a'));
    expect(new Set(['a', 'b', 'c', 'd', 'e', 'f'].map((i) => eventMeta(i).title)).size).toBeGreaterThan(1);
  });
  it('totals by tier; unknown tier falls back to standard', () => {
    expect(totalCents([{ priceTierId: 'tier-premium' }, { priceTierId: 'tier-balcony' }])).toBe(570000);
    expect(tierOf('nope').label).toBe('Standard');
  });
  it('formats rupees', () => expect(formatMoney(250000)).toContain('2,500'));
});

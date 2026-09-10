import { describe, expect, it } from 'vitest';
import { seatKey, type SeatMapState } from '@seatlock/domain';
import { groupByPerformance } from './snapshot-store.js';

describe('groupByPerformance', () => {
  it('splits a multi-performance SeatMapState by performanceId', () => {
    const state: SeatMapState = {
      [seatKey('perf-1', 'A-1')]: { status: 'HELD', section: 'orchestra', priceTierId: 'tier-standard', holdId: 'h1' },
      [seatKey('perf-2', 'A-1')]: { status: 'AVAILABLE', section: 'orchestra', priceTierId: 'tier-standard' },
    };
    const grouped = groupByPerformance(state);
    expect([...grouped.keys()].sort()).toEqual(['perf-1', 'perf-2']);
    expect(grouped.get('perf-1')).toEqual({ 'A-1': state[seatKey('perf-1', 'A-1')] });
    expect(grouped.get('perf-2')).toEqual({ 'A-1': state[seatKey('perf-2', 'A-1')] });
  });
});

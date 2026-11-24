import { describe, expect, it } from 'vitest';
import { seatKey, type SeatMapState } from '@seatlock/domain';
import type { KafkaProducer } from '@seatlock/messaging';
import { groupByPerformance, writeSnapshot } from './snapshot-store.js';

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

describe('writeSnapshot onlyPerformances', () => {
  const state: SeatMapState = {
    [seatKey('perf-1', 'A-1')]: { status: 'HELD', section: 's', priceTierId: 't', holdId: 'h1' },
    [seatKey('perf-2', 'A-1')]: { status: 'AVAILABLE', section: 's', priceTierId: 't' },
    [seatKey('perf-3', 'A-1')]: { status: 'AVAILABLE', section: 's', priceTierId: 't' },
  };
  const sentKeys = async (onlyPerformances?: ReadonlySet<string>): Promise<string[]> => {
    const keys: string[] = [];
    const producer = { send: async (_topic: string, key: string) => void keys.push(key) } as unknown as KafkaProducer;
    await writeSnapshot({ producer, partition: 4, state, offset: 9, idempotencyKeys: ['k'], onlyPerformances });
    return keys.sort();
  };

  it('writes a row only for the listed performances, and always the idempotency row last-marker', async () => {
    expect(await sentKeys(new Set(['perf-2']))).toEqual(['idempotency:4', 'perf-2:4']);
    expect(await sentKeys(new Set())).toEqual(['idempotency:4']); // nothing changed: just the marker row
  });

  it('writes every performance when no filter is given', async () => {
    expect(await sentKeys()).toEqual(['idempotency:4', 'perf-1:4', 'perf-2:4', 'perf-3:4']);
  });
});

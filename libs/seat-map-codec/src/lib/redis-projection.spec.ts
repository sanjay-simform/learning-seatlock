import { describe, expect, it } from 'vitest';
import { cancelFields, holdFields, parseSeatMapHash, releaseFields, seedFields, soldFields } from './redis-projection.js';

function fieldsToHash(fields: readonly string[]): Record<string, string> {
  const hash: Record<string, string> = {};
  for (let i = 0; i < fields.length; i += 2) {
    hash[fields[i] as string] = fields[i + 1] as string;
  }
  return hash;
}

describe('redis seat-map projection encoding', () => {
  it('seed then hold round-trips through the flat hash representation', () => {
    const seats = [
      { seatId: 'A-1', section: 'orchestra', priceTierId: 'tier-standard' },
      { seatId: 'A-2', section: 'orchestra', priceTierId: 'tier-standard' },
    ];

    let hash = fieldsToHash(seedFields(seats));
    expect(parseSeatMapHash(hash)).toEqual({
      'A-1': { seatId: 'A-1', section: 'orchestra', priceTierId: 'tier-standard', status: 'AVAILABLE', holdId: null },
      'A-2': { seatId: 'A-2', section: 'orchestra', priceTierId: 'tier-standard', status: 'AVAILABLE', holdId: null },
    });

    // A hold only touches status+holdId -- merge simulates Redis HSET semantics
    // (each field set independently, untouched fields survive).
    hash = { ...hash, ...fieldsToHash(holdFields(['A-1'], 'hold-1')) };
    const parsed = parseSeatMapHash(hash);
    expect(parsed['A-1']).toEqual({
      seatId: 'A-1',
      section: 'orchestra',
      priceTierId: 'tier-standard',
      status: 'HELD',
      holdId: 'hold-1',
    });
    // A-2 must be untouched by A-1's hold.
    expect(parsed['A-2']).toEqual({
      seatId: 'A-2',
      section: 'orchestra',
      priceTierId: 'tier-standard',
      status: 'AVAILABLE',
      holdId: null,
    });
  });

  it('releaseFields frees a seat', () => {
    const fields = releaseFields(['A-1']);
    expect(fields).toEqual(['A-1.status', 'AVAILABLE', 'A-1.holdId', '']);
    const seat = parseSeatMapHash({ 'A-1.status': 'AVAILABLE', 'A-1.holdId': '' })['A-1'];
    expect(seat?.status).toBe('AVAILABLE');
    expect(seat?.holdId).toBeNull();
  });

  it('sold keeps holdId; cancelled clears it', () => {
    let hash = fieldsToHash(seedFields([{ seatId: 'A-1', section: 's', priceTierId: 't' }, { seatId: 'A-2', section: 's', priceTierId: 't' }]));
    hash = { ...hash, ...fieldsToHash(holdFields(['A-1', 'A-2'], 'h1')), ...fieldsToHash(soldFields(['A-1'], 'h1')) };
    hash = { ...hash, ...fieldsToHash(cancelFields(['A-2'])) };
    const parsed = parseSeatMapHash(hash);
    expect(parsed['A-1']).toMatchObject({ status: 'SOLD', holdId: 'h1' });
    expect(parsed['A-2']).toMatchObject({ status: 'CANCELLED', holdId: null });
  });
});

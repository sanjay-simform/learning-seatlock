// Redis encoding for the live seat-map projection (see .claude/rules/decisions.md
// #11). One Hash per performance, with compound field names `${seatId}.${attr}`,
// so a hold only touches the two fields that actually changed -- no
// read-modify-write, and HGETALL still returns the whole seat map in one round
// trip (what the browser and realtime-gateway both want).

export interface SeatMapRow {
  readonly seatId: string;
  readonly section: string;
  readonly priceTierId: string;
  readonly status: 'AVAILABLE' | 'HELD' | 'SOLD' | 'CANCELLED';
  readonly holdId: string | null;
}

export function seedFields(seats: readonly { seatId: string; section: string; priceTierId: string }[]): string[] {
  const fields: string[] = [];
  for (const seat of seats) {
    fields.push(
      `${seat.seatId}.status`,
      'AVAILABLE',
      `${seat.seatId}.section`,
      seat.section,
      `${seat.seatId}.priceTierId`,
      seat.priceTierId,
      `${seat.seatId}.holdId`,
      '',
    );
  }
  return fields;
}

export function holdFields(seatIds: readonly string[], holdId: string): string[] {
  const fields: string[] = [];
  for (const seatId of seatIds) {
    fields.push(`${seatId}.status`, 'HELD', `${seatId}.holdId`, holdId);
  }
  return fields;
}

/** Parses HGETALL's flat {field: value} result back into one object per seat. */
export function parseSeatMapHash(hash: Record<string, string>): Record<string, SeatMapRow> {
  const seats: Record<string, SeatMapRow> = {};
  for (const [field, value] of Object.entries(hash)) {
    const dot = field.lastIndexOf('.');
    if (dot < 0) continue;
    const seatId = field.slice(0, dot);
    const attr = field.slice(dot + 1);
    const row = (seats[seatId] ??= {
      seatId,
      section: '',
      priceTierId: '',
      status: 'AVAILABLE',
      holdId: null,
    });
    switch (attr) {
      case 'status':
        seats[seatId] = {
          ...row,
          status: value === 'HELD' || value === 'SOLD' || value === 'CANCELLED' ? value : 'AVAILABLE',
        };
        break;
      case 'section':
        seats[seatId] = { ...row, section: value };
        break;
      case 'priceTierId':
        seats[seatId] = { ...row, priceTierId: value };
        break;
      case 'holdId':
        seats[seatId] = { ...row, holdId: value === '' ? null : value };
        break;
    }
  }
  return seats;
}

export function releaseFields(seatIds: readonly string[]): string[] {
  const fields: string[] = [];
  for (const seatId of seatIds) {
    fields.push(`${seatId}.status`, 'AVAILABLE', `${seatId}.holdId`, '');
  }
  return fields;
}

/** ReservationConfirmed: SOLD keeps the holdId (it is the order's hold). */
export function soldFields(seatIds: readonly string[], holdId: string): string[] {
  return seatIds.flatMap((seatId) => [`${seatId}.status`, 'SOLD', `${seatId}.holdId`, holdId]);
}

/** PerformanceCancelled: seat is void, not re-sellable; clears holdId. */
export function cancelFields(seatIds: readonly string[]): string[] {
  return seatIds.flatMap((seatId) => [`${seatId}.status`, 'CANCELLED', `${seatId}.holdId`, '']);
}

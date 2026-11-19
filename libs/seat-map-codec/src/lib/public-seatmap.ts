// What leaves the backend about seats: the public seat map (REST + realtime snapshot) and realtime
// deltas. holdId is deliberately absent: it is the checkout capability (POST /orders takes it,
// no auth yet), so only the client that made the hold learns it, from its own POST /holds.
// The projection stores (Redis/Postgres) keep holdId; it is stripped here, at the edge.

import type { DomainEvent } from '@seatlock/domain';
import { parseSeatMapHash, type SeatMapRow } from './redis-projection.js';

export type PublicSeat = Omit<SeatMapRow, 'holdId'>;

/** A delta may omit section/priceTierId: a status change only carries status; full rows (seed) fit too. */
export type PublicSeatDelta = Pick<PublicSeat, 'seatId' | 'status'> & Partial<Pick<PublicSeat, 'section' | 'priceTierId'>>;

export function publicSeatMap(hash: Record<string, string>): PublicSeat[] {
  return Object.values(parseSeatMapHash(hash)).map(({ seatId, section, priceTierId, status }) => ({
    seatId,
    section,
    priceTierId,
    status,
  }));
}

/** Seat deltas a domain event causes, or [] when it changes no seat. */
export function publicSeatDeltas(event: DomainEvent): PublicSeatDelta[] {
  const all = (seatIds: readonly string[], status: PublicSeat['status']) => seatIds.map((seatId) => ({ seatId, status }));
  switch (event.type) {
    case 'PerformanceSeeded':
      return event.seats.map(({ seatId, section, priceTierId }) => ({ seatId, section, priceTierId, status: 'AVAILABLE' }));
    case 'SeatsHeld':
      return all(event.seatIds, 'HELD');
    case 'HoldExpired':
      return all(event.seatIds, 'AVAILABLE');
    case 'ReservationConfirmed':
      return all(event.seatIds, 'SOLD');
    case 'PerformanceCancelled':
      return all(event.seatIds, 'CANCELLED');
    case 'PerformanceSeedRejected':
    case 'SeatsHeldRejected':
    case 'HoldExpireRejected':
    case 'HoldConfirmRejected':
      return []; // nothing to push -- the acting client already sees the REST response
  }
}

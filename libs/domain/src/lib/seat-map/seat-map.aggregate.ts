// The seat-map aggregate: pure decide/apply over SeatMapState. No I/O, no clock,
// no randomness, no DI — see .claude/rules/event-sourcing.md#aggregate-contract.
// This is what seat-writer runs, single-threaded, per partition — and one
// partition's state holds many performances, so every lookup goes through
// seatKey(performanceId, seatId), never a bare seatId. See types.ts.

import { seatKey, type Command, type DomainEvent, type SeatMapState, type SeatState } from './types.js';

export const initialSeatMapState: SeatMapState = {};

export function decide(state: SeatMapState, command: Command): readonly DomainEvent[] {
  switch (command.type) {
    case 'SeedPerformance': {
      const alreadySeeded = command.seats.some(
        (seat) => state[seatKey(command.performanceId, seat.seatId)] !== undefined,
      );
      if (alreadySeeded) {
        return [
          {
            type: 'PerformanceSeedRejected',
            performanceId: command.performanceId,
            reason: 'PERFORMANCE_ALREADY_SEEDED',
          },
        ];
      }
      return [
        {
          type: 'PerformanceSeeded',
          performanceId: command.performanceId,
          seats: command.seats,
        },
      ];
    }

    case 'HoldSeats': {
      for (const seatId of command.seatIds) {
        const seat = state[seatKey(command.performanceId, seatId)];
        if (!seat) {
          return [rejectHold(command, 'SEAT_UNKNOWN')];
        }
        if (seat.status !== 'AVAILABLE') {
          return [rejectHold(command, 'SEAT_NOT_AVAILABLE')];
        }
      }
      return [
        {
          type: 'SeatsHeld',
          performanceId: command.performanceId,
          seatIds: command.seatIds,
          holdId: command.holdId,
          heldAtMs: command.requestedAtMs,
        },
      ];
    }
  }
}

/** Total: must never throw. Events are facts that already happened. */
export function apply(state: SeatMapState, event: DomainEvent): SeatMapState {
  switch (event.type) {
    case 'PerformanceSeeded': {
      const next: Record<string, SeatState> = { ...state };
      for (const seat of event.seats) {
        next[seatKey(event.performanceId, seat.seatId)] = {
          status: 'AVAILABLE',
          section: seat.section,
          priceTierId: seat.priceTierId,
        };
      }
      return next;
    }

    case 'SeatsHeld': {
      const next: Record<string, SeatState> = { ...state };
      for (const seatId of event.seatIds) {
        const key = seatKey(event.performanceId, seatId);
        const seat = next[key];
        if (!seat) continue; // defensive only — decide() never allows this
        next[key] = { ...seat, status: 'HELD', holdId: event.holdId };
      }
      return next;
    }

    case 'PerformanceSeedRejected':
    case 'SeatsHeldRejected':
      return state; // rejections carry no state change
  }
}

function rejectHold(
  command: Extract<Command, { type: 'HoldSeats' }>,
  reason: 'SEAT_UNKNOWN' | 'SEAT_NOT_AVAILABLE',
): DomainEvent {
  return {
    type: 'SeatsHeldRejected',
    performanceId: command.performanceId,
    seatIds: command.seatIds,
    holdId: command.holdId,
    reason,
  };
}

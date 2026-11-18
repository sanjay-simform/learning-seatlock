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
      const ttl = command.ttlSeconds ?? 0;
      return [
        {
          type: 'SeatsHeld',
          performanceId: command.performanceId,
          seatIds: command.seatIds,
          holdId: command.holdId,
          heldAtMs: command.requestedAtMs,
          ...(ttl > 0 ? { expiresAtMs: command.requestedAtMs + ttl * 1000 } : {}),
        },
      ];
    }

    case 'ExpireHold': {
      // ponytail: O(seats in partition) scan per expiry; index holdId -> keys if profiling shows it matters.
      const prefix = `${command.performanceId}::`;
      const held = Object.entries(state).filter(
        ([key, seat]) => key.startsWith(prefix) && seat.status === 'HELD' && seat.holdId === command.holdId,
      );
      if (held.length === 0) return [rejectExpire(command, 'HOLD_NOT_FOUND')];
      const expired = held.every(
        ([, seat]) => seat.expiresAtMs !== undefined && command.nowMs >= seat.expiresAtMs,
      );
      if (!expired) return [rejectExpire(command, 'NOT_YET_EXPIRED')];
      return [
        {
          type: 'HoldExpired',
          performanceId: command.performanceId,
          seatIds: held.map(([key]) => key.slice(prefix.length)),
          holdId: command.holdId,
        },
      ];
    }

    case 'ConfirmReservation': {
      const prefix = `${command.performanceId}::`;
      const mine = Object.entries(state).filter(
        ([key, seat]) => key.startsWith(prefix) && seat.holdId === command.holdId,
      );
      const held = mine.filter(([, seat]) => seat.status === 'HELD');
      const sold = mine.filter(([, seat]) => seat.status === 'SOLD');
      // Expired (nowMs >= expiresAtMs) is not confirmable; no expiresAtMs = never expires.
      const live = held.length > 0 && held.every(([, s]) => s.expiresAtMs === undefined || command.nowMs < s.expiresAtMs);
      // Repeat confirm: nothing left HELD, seats already SOLD under this hold -> same fact again.
      const target = live ? held : held.length === 0 ? sold : [];
      if (target.length === 0) {
        return [
          { type: 'HoldConfirmRejected', performanceId: command.performanceId, holdId: command.holdId, reason: 'HOLD_NOT_FOUND' },
        ];
      }
      return [
        {
          type: 'ReservationConfirmed',
          performanceId: command.performanceId,
          seatIds: target.map(([key]) => key.slice(prefix.length)),
          holdId: command.holdId,
        },
      ];
    }

    case 'CancelPerformance': {
      const prefix = `${command.performanceId}::`;
      const open = Object.entries(state).filter(([key]) => key.startsWith(prefix));
      // Unknown or fully cancelled performance: no event (re-cancel is a no-op).
      if (open.every(([, seat]) => seat.status === 'CANCELLED')) return [];
      return [
        { type: 'PerformanceCancelled', performanceId: command.performanceId, seatIds: open.map(([key]) => key.slice(prefix.length)) },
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
        next[key] = {
          ...seat,
          status: 'HELD',
          holdId: event.holdId,
          ...(event.expiresAtMs !== undefined ? { expiresAtMs: event.expiresAtMs } : {}),
        };
      }
      return next;
    }

    case 'HoldExpired': {
      const next: Record<string, SeatState> = { ...state };
      for (const seatId of event.seatIds) {
        const key = seatKey(event.performanceId, seatId);
        const seat = next[key];
        if (!seat || seat.status !== 'HELD' || seat.holdId !== event.holdId) continue; // defensive: never free someone else's hold or a SOLD seat
        next[key] = {
          status: 'AVAILABLE',
          section: seat.section,
          priceTierId: seat.priceTierId,
        };
      }
      return next;
    }

    case 'ReservationConfirmed': {
      const next: Record<string, SeatState> = { ...state };
      for (const seatId of event.seatIds) {
        const key = seatKey(event.performanceId, seatId);
        const seat = next[key];
        // Only HELD under this hold becomes SOLD; repeat confirms and foreign seats are untouched.
        if (!seat || seat.status !== 'HELD' || seat.holdId !== event.holdId) continue;
        next[key] = { status: 'SOLD', section: seat.section, priceTierId: seat.priceTierId, holdId: event.holdId };
      }
      return next;
    }

    case 'PerformanceCancelled': {
      const next: Record<string, SeatState> = { ...state };
      for (const seatId of event.seatIds) {
        const key = seatKey(event.performanceId, seatId);
        const seat = next[key];
        if (!seat) continue;
        next[key] = { status: 'CANCELLED', section: seat.section, priceTierId: seat.priceTierId };
      }
      return next;
    }

    case 'HoldConfirmRejected':
    case 'PerformanceSeedRejected':
    case 'SeatsHeldRejected':
    case 'HoldExpireRejected':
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

function rejectExpire(
  command: Extract<Command, { type: 'ExpireHold' }>,
  reason: 'HOLD_NOT_FOUND' | 'NOT_YET_EXPIRED',
): DomainEvent {
  return { type: 'HoldExpireRejected', performanceId: command.performanceId, holdId: command.holdId, reason };
}

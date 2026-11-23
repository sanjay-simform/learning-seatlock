// The seat-map aggregate: pure decide/apply over SeatMapState. No I/O, no clock,
// no randomness, no DI — see .claude/rules/event-sourcing.md#aggregate-contract.
// This is what seat-writer runs, single-threaded, per partition — and one
// partition's state holds many performances, so every lookup goes through
// seatKey(performanceId, seatId), never a bare seatId. See types.ts.

import { seatKey, type Command, type DomainEvent, type SeatMapState, type SeatState } from './types.js';

export type MutableSeatMapState = Record<string, SeatState>;

// Derived lookup: performanceId -> holdId -> seat keys that carry that holdId (HELD or SOLD).
// A cache of the state, never part of it: snapshots and the state shape are unchanged. It exists so
// ExpireHold/ConfirmReservation are O(seats in the hold), not O(seats in the partition) (Phase 9:
// ~50 expiries/s at 160k seats). Keyed by state identity: `applyInPlace` maintains an existing index;
// a state without one (fresh copy, restore) gets it built lazily on first decide. Never mutate a
// state by any other route.
type HoldIndex = Map<string, Map<string, Set<string>>>;
const holdIndexes = new WeakMap<object, HoldIndex>();

function holdIndexFor(state: SeatMapState): HoldIndex {
  let index = holdIndexes.get(state);
  if (index) return index;
  index = new Map();
  for (const [key, seat] of Object.entries(state)) {
    if (seat.holdId !== undefined) indexAdd(index, key.slice(0, key.indexOf('::')), seat.holdId, key);
  }
  holdIndexes.set(state, index);
  return index;
}

function indexAdd(index: HoldIndex, performanceId: string, holdId: string, key: string): void {
  let holds = index.get(performanceId);
  if (!holds) index.set(performanceId, (holds = new Map()));
  let keys = holds.get(holdId);
  if (!keys) holds.set(holdId, (keys = new Set()));
  keys.add(key);
}

function indexRemove(index: HoldIndex, performanceId: string, holdId: string, key: string): void {
  const holds = index.get(performanceId);
  const keys = holds?.get(holdId);
  if (!holds || !keys) return;
  keys.delete(key);
  if (keys.size === 0) holds.delete(holdId);
  if (holds.size === 0) index.delete(performanceId);
}

/** Seats of one performance carrying `holdId`, as [key, seat], sorted so the emitted seatIds do not
 *  depend on whether the index was built lazily or maintained incrementally (replay-deterministic). */
function seatsOfHold(state: SeatMapState, performanceId: string, holdId: string): [string, SeatState][] {
  const keys = holdIndexFor(state).get(performanceId)?.get(holdId);
  if (!keys) return [];
  return [...keys]
    .sort((a, b) => a.localeCompare(b, 'en', { numeric: true }))
    .flatMap((key) => {
      const seat = state[key];
      return seat ? [[key, seat] as [string, SeatState]] : [];
    });
}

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
      const prefix = `${command.performanceId}::`;
      const held = seatsOfHold(state, command.performanceId, command.holdId).filter(([, seat]) => seat.status === 'HELD');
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
      const mine = seatsOfHold(state, command.performanceId, command.holdId);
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
/** Pure: copies `state` once, then applies. For specs and anywhere a fold must not touch its input. */
export function apply(state: SeatMapState, event: DomainEvent): SeatMapState {
  const next: MutableSeatMapState = { ...state };
  applyInPlace(next, event);
  return next;
}

/** MUTATES `state` (O(seats in the event), not O(seats in the partition)). The writer owns its
 *  partition state exclusively, so it folds with this; a per-event `{...state}` copy cost 8.75ms at
 *  20k seats and 88ms at 100k (Phase 9 load test). Never pass `initialSeatMapState` or a state
 *  someone else still reads. Total, never throws: events are facts. */
export function applyInPlace(state: MutableSeatMapState, event: DomainEvent): void {
  const index = holdIndexes.get(state); // undefined until a decide built it; then kept in step below
  switch (event.type) {
    case 'PerformanceSeeded':
      for (const seat of event.seats) {
        state[seatKey(event.performanceId, seat.seatId)] = {
          status: 'AVAILABLE',
          section: seat.section,
          priceTierId: seat.priceTierId,
        };
      }
      return;

    case 'SeatsHeld':
      for (const seatId of event.seatIds) {
        const key = seatKey(event.performanceId, seatId);
        const seat = state[key];
        if (!seat) continue; // defensive only — decide() never allows this
        if (index && seat.holdId !== undefined) indexRemove(index, event.performanceId, seat.holdId, key);
        state[key] = {
          ...seat,
          status: 'HELD',
          holdId: event.holdId,
          ...(event.expiresAtMs !== undefined ? { expiresAtMs: event.expiresAtMs } : {}),
        };
        if (index) indexAdd(index, event.performanceId, event.holdId, key);
      }
      return;

    case 'HoldExpired':
      for (const seatId of event.seatIds) {
        const key = seatKey(event.performanceId, seatId);
        const seat = state[key];
        if (!seat || seat.status !== 'HELD' || seat.holdId !== event.holdId) continue; // defensive: never free someone else's hold or a SOLD seat
        if (index) indexRemove(index, event.performanceId, event.holdId, key);
        state[key] = { status: 'AVAILABLE', section: seat.section, priceTierId: seat.priceTierId };
      }
      return;

    case 'ReservationConfirmed':
      for (const seatId of event.seatIds) {
        const key = seatKey(event.performanceId, seatId);
        const seat = state[key];
        // Only HELD under this hold becomes SOLD; repeat confirms and foreign seats are untouched.
        if (!seat || seat.status !== 'HELD' || seat.holdId !== event.holdId) continue;
        state[key] = { status: 'SOLD', section: seat.section, priceTierId: seat.priceTierId, holdId: event.holdId };
      }
      return;

    case 'PerformanceCancelled':
      for (const seatId of event.seatIds) {
        const key = seatKey(event.performanceId, seatId);
        const seat = state[key];
        if (!seat) continue;
        if (index && seat.holdId !== undefined) indexRemove(index, event.performanceId, seat.holdId, key);
        state[key] = { status: 'CANCELLED', section: seat.section, priceTierId: seat.priceTierId };
      }
      return;

    case 'HoldConfirmRejected':
    case 'PerformanceSeedRejected':
    case 'SeatsHeldRejected':
    case 'HoldExpireRejected':
      return; // rejections carry no state change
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

// Pure domain types for the seat-map aggregate. Deliberately independent of the
// protobuf wire types in @seatlock/contracts — mapping wire <-> domain happens at
// the seat-writer's Kafka boundary, not here. See .claude/rules/event-sourcing.md.

export interface SeatDef {
  readonly seatId: string;
  readonly section: string;
  readonly priceTierId: string;
}

export type SeatStatus = 'AVAILABLE' | 'HELD' | 'SOLD' | 'CANCELLED';

export interface SeatState {
  readonly status: SeatStatus;
  readonly section: string;
  readonly priceTierId: string;
  readonly holdId?: string;
  readonly expiresAtMs?: number;
}

/**
 * All seats known to this PARTITION — one instance of this state is held per
 * Kafka partition (see .claude/rules/architecture.md#why-single-writer), and one
 * partition holds MANY performances (hash-partitioned by performanceId). Every
 * performance reuses the same seat labels ("A-1" exists in every venue), so keys
 * are composite — see seatKey() — never a bare seatId.
 */
export type SeatMapState = Readonly<Record<string, SeatState>>;

/** The only correct way to build a SeatMapState key. Never index by seatId alone. */
export function seatKey(performanceId: string, seatId: string): string {
  return `${performanceId}::${seatId}`;
}

export type RejectionReason =
  | 'SEAT_NOT_AVAILABLE'
  | 'SEAT_UNKNOWN'
  | 'PERFORMANCE_ALREADY_SEEDED'
  | 'HOLD_NOT_FOUND'
  | 'NOT_YET_EXPIRED';

// --- Commands (imperative, may be rejected) ---

export interface SeedPerformanceCommand {
  readonly type: 'SeedPerformance';
  readonly performanceId: string;
  readonly seats: readonly SeatDef[];
  readonly requestedAtMs: number;
}

export interface HoldSeatsCommand {
  readonly type: 'HoldSeats';
  readonly performanceId: string;
  readonly seatIds: readonly string[];
  readonly holdId: string;
  readonly requestedAtMs: number;
  readonly ttlSeconds?: number;
  /** Client retry-dedupe key; the codec falls back to holdId when absent. */
  readonly idempotencyKey?: string;
}

export interface ExpireHoldCommand {
  readonly type: 'ExpireHold';
  readonly performanceId: string;
  readonly holdId: string;
  readonly nowMs: number;
}

export interface ConfirmReservationCommand {
  readonly type: 'ConfirmReservation';
  readonly performanceId: string;
  readonly holdId: string;
  readonly nowMs: number;
}

export interface CancelPerformanceCommand {
  readonly type: 'CancelPerformance';
  readonly performanceId: string;
  readonly requestedAtMs: number;
}

export type Command =
  | SeedPerformanceCommand
  | HoldSeatsCommand
  | ExpireHoldCommand
  | ConfirmReservationCommand
  | CancelPerformanceCommand;

// --- Events (past-tense facts, never rejected — a "rejected" event is still a
// fact: the fact that the command was refused) ---

export interface PerformanceSeededEvent {
  readonly type: 'PerformanceSeeded';
  readonly performanceId: string;
  readonly seats: readonly SeatDef[];
}

export interface PerformanceSeedRejectedEvent {
  readonly type: 'PerformanceSeedRejected';
  readonly performanceId: string;
  readonly reason: RejectionReason;
}

export interface SeatsHeldEvent {
  readonly type: 'SeatsHeld';
  readonly performanceId: string;
  readonly seatIds: readonly string[];
  readonly holdId: string;
  readonly heldAtMs: number;
  readonly expiresAtMs?: number;
}

export interface SeatsHeldRejectedEvent {
  readonly type: 'SeatsHeldRejected';
  readonly performanceId: string;
  readonly seatIds: readonly string[];
  readonly holdId: string;
  readonly reason: RejectionReason;
}

export interface HoldExpiredEvent {
  readonly type: 'HoldExpired';
  readonly performanceId: string;
  readonly seatIds: readonly string[];
  readonly holdId: string;
}

export interface HoldExpireRejectedEvent {
  readonly type: 'HoldExpireRejected';
  readonly performanceId: string;
  readonly holdId: string;
  readonly reason: RejectionReason;
}

export interface ReservationConfirmedEvent {
  readonly type: 'ReservationConfirmed';
  readonly performanceId: string;
  readonly seatIds: readonly string[];
  readonly holdId: string;
}

export interface HoldConfirmRejectedEvent {
  readonly type: 'HoldConfirmRejected';
  readonly performanceId: string;
  readonly holdId: string;
  readonly reason: RejectionReason;
}

export interface PerformanceCancelledEvent {
  readonly type: 'PerformanceCancelled';
  readonly performanceId: string;
  readonly seatIds: readonly string[];
}

export type DomainEvent =
  | PerformanceSeededEvent
  | PerformanceSeedRejectedEvent
  | SeatsHeldEvent
  | SeatsHeldRejectedEvent
  | HoldExpiredEvent
  | HoldExpireRejectedEvent
  | ReservationConfirmedEvent
  | HoldConfirmRejectedEvent
  | PerformanceCancelledEvent;

// Pure domain types for the waiting room. Independent of protobuf wire types.

export type TicketStatus = 'WAITING' | 'ADMITTED' | 'LEFT' | 'EXPIRED';

export interface Ticket {
  readonly status: TicketStatus;
  /** Join order within the performance, starting at 1. */
  readonly seq: number;
  /** Set while ADMITTED (and kept after EXPIRED/LEFT). */
  readonly admittedUntilMs?: number;
}

export interface PerformanceQueue {
  /** Next seq to hand out: max(seq) + 1. */
  readonly nextSeq: number;
  readonly tickets: Readonly<Record<string, Ticket>>;
}

export interface WaitingRoomState {
  readonly performances: Readonly<Record<string, PerformanceQueue>>;
}

export type WaitingRoomInput =
  | { readonly type: 'JoinQueue'; readonly performanceId: string; readonly ticketId: string; readonly nowMs: number }
  | { readonly type: 'LeaveQueue'; readonly performanceId: string; readonly ticketId: string }
  | {
      readonly type: 'AdmitTick';
      readonly performanceId: string;
      readonly nowMs: number;
      readonly capacity: number;
      readonly batchSize: number;
      readonly admissionTtlMs: number;
    };

export type WaitingRoomEvent =
  | {
      readonly type: 'QueueJoined';
      readonly performanceId: string;
      readonly ticketId: string;
      readonly seq: number;
      readonly joinedAtMs: number;
    }
  | {
      readonly type: 'TicketAdmitted';
      readonly performanceId: string;
      readonly ticketId: string;
      readonly seq: number;
      readonly admittedUntilMs: number;
    }
  | { readonly type: 'TicketLeft'; readonly performanceId: string; readonly ticketId: string }
  | { readonly type: 'AdmissionExpired'; readonly performanceId: string; readonly ticketId: string };

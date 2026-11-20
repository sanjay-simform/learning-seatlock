import type {
  PerformanceQueue,
  Ticket,
  WaitingRoomEvent,
  WaitingRoomInput,
  WaitingRoomState,
} from './types.js';

// CONTRACT: `apply` mutates the per-performance queue of the state it is given (O(1) per fact; copying
// the ticket map per fact made a 20k-ticket restore take ~55s). The host owns its state exclusively;
// never reuse a state after applying to it. `initial` stays pristine: a performance's first fact
// copies the top-level map once and creates a FRESH queue, so no fold ever mutates `initial`.
type MutableQueue = { nextSeq: number; tickets: Record<string, Ticket> };

export const initialWaitingRoomState: WaitingRoomState = { performances: {} };

const emptyQueue: PerformanceQueue = { nextSeq: 1, tickets: {} };

const bySeq = (a: [string, Ticket], b: [string, Ticket]): number => a[1].seq - b[1].seq;

/** Tickets of a performance with the given status, ascending seq. */
function ticketsWith(q: PerformanceQueue, status: Ticket['status']): [string, Ticket][] {
  return Object.entries(q.tickets)
    .filter(([, t]) => t.status === status)
    .sort(bySeq);
}

export function decide(state: WaitingRoomState, input: WaitingRoomInput): WaitingRoomEvent[] {
  const q = state.performances[input.performanceId] ?? emptyQueue;
  switch (input.type) {
    case 'JoinQueue':
      if (q.tickets[input.ticketId]) return [];
      return [
        {
          type: 'QueueJoined',
          performanceId: input.performanceId,
          ticketId: input.ticketId,
          seq: q.nextSeq,
          joinedAtMs: input.nowMs,
        },
      ];
    case 'LeaveQueue': {
      const status = q.tickets[input.ticketId]?.status;
      if (status !== 'WAITING' && status !== 'ADMITTED') return [];
      return [{ type: 'TicketLeft', performanceId: input.performanceId, ticketId: input.ticketId }];
    }
    case 'AdmitTick': {
      const admittedNow = ticketsWith(q, 'ADMITTED');
      const lapsed = admittedNow.filter(([, t]) => (t.admittedUntilMs ?? 0) <= input.nowMs);
      const stillAdmitted = admittedNow.length - lapsed.length;
      const slots = Math.max(0, Math.min(input.batchSize, input.capacity - stillAdmitted));
      const events: WaitingRoomEvent[] = lapsed.map(([ticketId]) => ({
        type: 'AdmissionExpired',
        performanceId: input.performanceId,
        ticketId,
      }));
      for (const [ticketId, t] of ticketsWith(q, 'WAITING').slice(0, slots)) {
        events.push({
          type: 'TicketAdmitted',
          performanceId: input.performanceId,
          ticketId,
          seq: t.seq,
          admittedUntilMs: input.nowMs + input.admissionTtlMs,
        });
      }
      return events;
    }
  }
}

function withTicket(state: WaitingRoomState, performanceId: string, ticketId: string, ticket: Ticket): WaitingRoomState {
  const existing = state.performances[performanceId] as MutableQueue | undefined;
  if (!existing) {
    return { performances: { ...state.performances, [performanceId]: { nextSeq: ticket.seq + 1, tickets: { [ticketId]: ticket } } } };
  }
  existing.tickets[ticketId] = ticket;
  existing.nextSeq = Math.max(existing.nextSeq, ticket.seq + 1);
  return state;
}

/** Terminal states (LEFT/EXPIRED) never overwrite each other. */
const live = (t: Ticket | undefined): t is Ticket => t?.status === 'WAITING' || t?.status === 'ADMITTED';

/** Total fold: facts already happened. Sets state, never accumulates, so a duplicated fact is harmless. */
export function apply(state: WaitingRoomState, event: WaitingRoomEvent): WaitingRoomState {
  const { performanceId, ticketId } = event;
  const prev = state.performances[performanceId]?.tickets[ticketId];
  switch (event.type) {
    case 'QueueJoined':
      return prev ? state : withTicket(state, performanceId, ticketId, { status: 'WAITING', seq: event.seq });
    case 'TicketAdmitted':
      if (prev && prev.status !== 'WAITING') return state; // duplicate/stale: never revive a terminal ticket
      return withTicket(state, performanceId, ticketId, {
        status: 'ADMITTED',
        seq: event.seq,
        admittedUntilMs: event.admittedUntilMs,
      });
    case 'TicketLeft':
      return live(prev) ? withTicket(state, performanceId, ticketId, { ...prev, status: 'LEFT' }) : state;
    case 'AdmissionExpired':
      return live(prev) ? withTicket(state, performanceId, ticketId, { ...prev, status: 'EXPIRED' }) : state;
  }
}

/** Performances with any WAITING or ADMITTED ticket (the ones a tick must visit). */
export function activePerformances(state: WaitingRoomState): string[] {
  return Object.entries(state.performances)
    .filter(([, q]) => Object.values(q.tickets).some((t) => t.status === 'WAITING' || t.status === 'ADMITTED'))
    .map(([id]) => id);
}

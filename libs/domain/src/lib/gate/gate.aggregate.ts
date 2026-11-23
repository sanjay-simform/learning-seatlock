import type { GateEntry, GateState, TicketScannedFact, TicketView } from './types.js';

export const initialGateState: GateState = { performances: {} };

function entryKey(gateId: string, deviceSeq: number): string {
  return `${gateId}#${deviceSeq}`;
}

/**
 * Reconciliation fold: pure, total, never mutates `state`. Commutative and idempotent: entries are a
 * set keyed by (gateId, deviceSeq); a conflicting re-delivery keeps the smaller scannedAtMs. Only
 * ACCEPTED scans count; rejections are ignored.
 */
export function apply(state: GateState, fact: TicketScannedFact): GateState {
  if (fact.outcome !== 'ACCEPTED') return state;
  const key = entryKey(fact.gateId, fact.deviceSeq);
  const perf = state.performances[fact.performanceId] ?? {};
  const prior = perf[fact.ticketId]?.entries[key];
  if (prior !== undefined && prior.scannedAtMs <= fact.scannedAtMs) return state;
  const entry: GateEntry = { gateId: fact.gateId, deviceSeq: fact.deviceSeq, scannedAtMs: fact.scannedAtMs };
  return {
    performances: {
      ...state.performances,
      [fact.performanceId]: {
        ...perf,
        [fact.ticketId]: { entries: { ...perf[fact.ticketId]?.entries, [key]: entry } },
      },
    },
  };
}

function before(a: GateEntry, b: GateEntry): boolean {
  if (a.scannedAtMs !== b.scannedAtMs) return a.scannedAtMs < b.scannedAtMs;
  if (a.gateId !== b.gateId) return a.gateId < b.gateId;
  return a.deviceSeq < b.deviceSeq;
}

export function ticketView(state: GateState, performanceId: string, ticketId: string): TicketView | undefined {
  const all = Object.values(state.performances[performanceId]?.[ticketId]?.entries ?? {});
  let first: GateEntry | undefined;
  for (const e of all) if (first === undefined || before(e, first)) first = e;
  if (first === undefined) return undefined;
  return { status: all.length > 1 ? 'DUPLICATE_ENTRY' : 'ENTERED', first, entryCount: all.length };
}

export const gateMachine = { initial: initialGateState, apply };

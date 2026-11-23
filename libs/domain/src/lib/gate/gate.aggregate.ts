import type { GateEntry, GateState, TicketScannedFact, TicketView } from './types.js';

export const initialGateState: GateState = { performances: {} };

/** Own-property read: ids are untrusted ('constructor', 'toString' must not resolve to inherited members). */
function own<V>(map: Readonly<Record<string, V>>, key: string): V | undefined {
  return Object.hasOwn(map, key) ? map[key] : undefined;
}

function entryKey(gateId: string, deviceSeq: number): string {
  return `${gateId}#${deviceSeq}`;
}

/**
 * Reconciliation fold: pure, total, never mutates `state`. Commutative and idempotent: entries are a
 * set keyed by (gateId, deviceSeq); a conflicting re-delivery keeps the smaller scannedAtMs. Only
 * ACCEPTED scans count; rejections are ignored. Ids are untrusted: reads are own-property only and
 * computed-key writes define own properties, so no id can touch a prototype.
 * `gateMachine` is `{initial, apply}` with no `decide` by design (scans are facts from devices, not commands).
 */
export function apply(state: GateState, fact: TicketScannedFact): GateState {
  if (fact.outcome !== 'ACCEPTED') return state;
  const key = entryKey(fact.gateId, fact.deviceSeq);
  const perf = own(state.performances, fact.performanceId) ?? {};
  const ticket = own(perf, fact.ticketId);
  const prior = ticket && own(ticket.entries, key);
  if (prior !== undefined && prior.scannedAtMs <= fact.scannedAtMs) return state;
  const entry: GateEntry = { gateId: fact.gateId, deviceSeq: fact.deviceSeq, scannedAtMs: fact.scannedAtMs };
  return {
    performances: {
      ...state.performances,
      [fact.performanceId]: {
        ...perf,
        [fact.ticketId]: { entries: { ...ticket?.entries, [key]: entry } },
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
  const perf = own(state.performances, performanceId);
  const ticket = perf && own(perf, ticketId);
  const all = Object.values(ticket?.entries ?? {});
  let first: GateEntry | undefined;
  for (const e of all) if (first === undefined || before(e, first)) first = e;
  if (first === undefined) return undefined;
  return { status: all.length > 1 ? 'DUPLICATE_ENTRY' : 'ENTERED', first, entryCount: all.length };
}

export const gateMachine = { initial: initialGateState, apply };

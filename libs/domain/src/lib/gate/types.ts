// Pure domain types for gate scan reconciliation. Independent of protobuf wire types.

export type ScanOutcomeName = 'ACCEPTED' | 'REJECTED_INVALID' | 'REJECTED_REVOKED' | 'REJECTED_DUPLICATE_LOCAL';

/** One scan at a gate device (fact on seatlock.scans.v1). */
export interface TicketScannedFact {
  readonly performanceId: string;
  readonly ticketId: string;
  readonly gateId: string;
  readonly deviceSeq: number;
  readonly scannedAtMs: number;
  readonly outcome: ScanOutcomeName;
}

export interface GateEntry {
  readonly gateId: string;
  readonly deviceSeq: number;
  readonly scannedAtMs: number;
}

export interface TicketEntries {
  /** Key `${gateId}#${deviceSeq}`: injective even when gateId contains '#', because deviceSeq is an integer (no '#'). */
  readonly entries: Readonly<Record<string, GateEntry>>;
}

export interface GateState {
  /** performanceId -> ticketId -> entries */
  readonly performances: Readonly<Record<string, Readonly<Record<string, TicketEntries>>>>;
}

export interface TicketView {
  readonly status: 'ENTERED' | 'DUPLICATE_ENTRY';
  readonly first: GateEntry;
  readonly entryCount: number;
}

import { verifyTicket } from '@seatlock/ticket-credential';

// Pure offline scanner device. State in, new state out; never mutates its input, no I/O/clock/random.

export type ScanOutcome = 'ACCEPTED' | 'REJECTED_INVALID' | 'REJECTED_REVOKED' | 'REJECTED_DUPLICATE_LOCAL';

export interface OutboxEntry {
  readonly performanceId: string;
  /** '' for REJECTED_INVALID: the credential is untrusted, no ticket id can be claimed. */
  readonly ticketId: string;
  readonly gateId: string;
  readonly deviceSeq: number;
  readonly scannedAtMs: number;
  readonly outcome: ScanOutcome;
}

export interface Manifest {
  readonly revoked: readonly string[];
  readonly generatedAtMs: number;
}

export interface Scanner {
  readonly gateId: string;
  readonly publicKeyPem: string;
  readonly nextSeq: number;
  /** Ascending deviceSeq, gapless from the oldest unacked entry. */
  readonly outbox: readonly OutboxEntry[];
  /** performanceId -> accepted ticketIds. Maps/Sets, so ids like `__proto__` are plain strings and nothing is concatenated. */
  readonly accepted: ReadonlyMap<string, ReadonlySet<string>>;
  /** Revoked ticket ids from the latest manifest. */
  readonly revoked: ReadonlySet<string>;
  readonly manifestAtMs: number;
}

export function createScanner(opts: { gateId: string; publicKeyPem: string }): Scanner {
  return {
    gateId: opts.gateId,
    publicKeyPem: opts.publicKeyPem,
    nextSeq: 1,
    outbox: [],
    accepted: new Map(),
    revoked: new Set(),
    manifestAtMs: 0,
  };
}

export function scan(
  s: Scanner,
  credential: string,
  performanceId: string,
  nowMs: number,
): [Scanner, ScanOutcome] {
  const claims = verifyTicket(s.publicKeyPem, credential);
  const valid = claims !== undefined && claims.performanceId === performanceId;
  const ticketId = valid ? claims.ticketId : '';

  let outcome: ScanOutcome;
  if (!valid) outcome = 'REJECTED_INVALID';
  else if (s.revoked.has(ticketId)) outcome = 'REJECTED_REVOKED';
  else if (s.accepted.get(performanceId)?.has(ticketId)) outcome = 'REJECTED_DUPLICATE_LOCAL';
  else outcome = 'ACCEPTED';

  const entry: OutboxEntry = {
    performanceId,
    ticketId,
    gateId: s.gateId,
    deviceSeq: s.nextSeq,
    scannedAtMs: nowMs,
    outcome,
  };
  // ponytail: outbox is copied on every scan (rejects too) and accepted on every accept; acked never prunes
  // accepted. Ceiling = a few ms/scan at 20-50k tickets; use mutable-owned state or a persistent structure past that.
  const accepted =
    outcome === 'ACCEPTED'
      ? new Map(s.accepted).set(performanceId, new Set(s.accepted.get(performanceId)).add(ticketId))
      : s.accepted;
  return [{ ...s, nextSeq: s.nextSeq + 1, outbox: [...s.outbox, entry], accepted }, outcome];
}

export function pendingBatch(s: Scanner, max: number): OutboxEntry[] {
  return s.outbox.slice(0, Math.max(0, max));
}

export function acked(s: Scanner, upToSeq: number): Scanner {
  if (!Number.isFinite(upToSeq)) return s;
  const outbox = s.outbox.filter((e) => e.deviceSeq > upToSeq);
  return outbox.length === s.outbox.length ? s : { ...s, outbox };
}

export function applyManifest(s: Scanner, m: Manifest): Scanner {
  if (!Number.isFinite(m.generatedAtMs) || !(m.generatedAtMs >= s.manifestAtMs)) return s;
  return { ...s, revoked: new Set(m.revoked), manifestAtMs: m.generatedAtMs };
}

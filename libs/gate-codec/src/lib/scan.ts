// TicketScannedFact <-> protobuf for seatlock.scans.v1.

import { create } from '@bufbuild/protobuf';
import { ScanOutcome, TicketScannedSchema, type Envelope } from '@seatlock/contracts';
import type { ScanOutcomeName, TicketScannedFact } from '@seatlock/domain';
import { packEnvelope, unpackPayload, type EnvelopeMeta, type PackedEnvelope } from '@seatlock/messaging';
import { GateCodecError } from './errors.js';

const MAX_SAFE = BigInt(Number.MAX_SAFE_INTEGER);

const toWire: Record<ScanOutcomeName, ScanOutcome> = {
  ACCEPTED: ScanOutcome.ACCEPTED,
  REJECTED_INVALID: ScanOutcome.REJECTED_INVALID,
  REJECTED_REVOKED: ScanOutcome.REJECTED_REVOKED,
  REJECTED_DUPLICATE_LOCAL: ScanOutcome.REJECTED_DUPLICATE_LOCAL,
};
const fromWire = new Map<ScanOutcome, ScanOutcomeName>(
  (Object.entries(toWire) as [ScanOutcomeName, ScanOutcome][]).map(([name, wire]) => [wire, name]),
);

export function encodeTicketScanned(fact: TicketScannedFact, meta: EnvelopeMeta): PackedEnvelope {
  return packEnvelope(
    TicketScannedSchema,
    create(TicketScannedSchema, {
      performanceId: fact.performanceId,
      ticketId: fact.ticketId,
      gateId: fact.gateId,
      deviceSeq: BigInt(fact.deviceSeq),
      scannedAtMs: BigInt(fact.scannedAtMs),
      outcome: toWire[fact.outcome],
    }),
    meta,
  );
}

/** gateMachine (domain) is {initial, apply} with no decide by design: scans are device facts.
 *  undefined ONLY for an unknown envelope type (forward compat). THROWS GateCodecError on a known
 *  type with an empty id or an unknown/UNSPECIFIED outcome (a dropped scan hides a duplicate entry). */
export function decodeTicketScanned(envelope: Envelope): TicketScannedFact | undefined {
  if (envelope.type !== TicketScannedSchema.typeName) return undefined;
  const m = unpackPayload(envelope, TicketScannedSchema);
  if (m.performanceId === '' || m.ticketId === '' || m.gateId === '') {
    throw new GateCodecError('TicketScanned: empty performanceId/ticketId/gateId');
  }
  if (m.deviceSeq < 1n || m.deviceSeq > MAX_SAFE) throw new GateCodecError(`TicketScanned: invalid deviceSeq ${m.deviceSeq}`);
  if (m.scannedAtMs < 0n || m.scannedAtMs > MAX_SAFE) throw new GateCodecError(`TicketScanned: invalid scannedAtMs ${m.scannedAtMs}`);
  const outcome = fromWire.get(m.outcome);
  if (outcome === undefined) throw new GateCodecError(`TicketScanned: unknown outcome ${m.outcome}`);
  return {
    performanceId: m.performanceId,
    ticketId: m.ticketId,
    gateId: m.gateId,
    deviceSeq: Number(m.deviceSeq),
    scannedAtMs: Number(m.scannedAtMs),
    outcome,
  };
}

/** Kafka key = performanceId. */
export function keyForTicketScanned(fact: TicketScannedFact): string {
  return fact.performanceId;
}

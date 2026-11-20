// WaitingRoomEvent <-> protobuf for seatlock.waiting-room.v1.

import { create } from '@bufbuild/protobuf';
import {
  AdmissionExpiredSchema,
  QueueJoinedSchema,
  TicketAdmittedSchema,
  TicketLeftSchema,
  type Envelope,
} from '@seatlock/contracts';
import type { WaitingRoomEvent } from '@seatlock/domain';
import { packEnvelope, unpackPayload, type EnvelopeMeta, type PackedEnvelope } from '@seatlock/messaging';
import { WaitingRoomCodecError } from './errors.js';

function requireIds(type: string, performanceId: string, ticketId: string): void {
  if (performanceId === '' || ticketId === '') throw new WaitingRoomCodecError(`${type}: empty performanceId/ticketId`);
}

export function encodeWaitingRoomEvent(event: WaitingRoomEvent, meta: EnvelopeMeta): PackedEnvelope {
  const ref = { performanceId: event.performanceId, ticketId: event.ticketId };
  switch (event.type) {
    case 'QueueJoined':
      return packEnvelope(
        QueueJoinedSchema,
        create(QueueJoinedSchema, { ...ref, seq: event.seq, joinedAtMs: BigInt(event.joinedAtMs) }),
        meta,
      );
    case 'TicketAdmitted':
      return packEnvelope(
        TicketAdmittedSchema,
        create(TicketAdmittedSchema, { ...ref, seq: event.seq, admittedUntilMs: BigInt(event.admittedUntilMs) }),
        meta,
      );
    case 'TicketLeft':
      return packEnvelope(TicketLeftSchema, create(TicketLeftSchema, ref), meta);
    case 'AdmissionExpired':
      return packEnvelope(AdmissionExpiredSchema, create(AdmissionExpiredSchema, ref), meta);
  }
}

/** undefined ONLY for an unknown envelope type (forward compat). THROWS WaitingRoomCodecError on a
 *  known type with an empty id (restore replays this topic; a dropped fact corrupts the queue). */
export function decodeWaitingRoomEvent(envelope: Envelope): WaitingRoomEvent | undefined {
  switch (envelope.type) {
    case QueueJoinedSchema.typeName: {
      const m = unpackPayload(envelope, QueueJoinedSchema);
      requireIds('QueueJoined', m.performanceId, m.ticketId);
      return { type: 'QueueJoined', performanceId: m.performanceId, ticketId: m.ticketId, seq: m.seq, joinedAtMs: Number(m.joinedAtMs) };
    }
    case TicketAdmittedSchema.typeName: {
      const m = unpackPayload(envelope, TicketAdmittedSchema);
      requireIds('TicketAdmitted', m.performanceId, m.ticketId);
      return {
        type: 'TicketAdmitted',
        performanceId: m.performanceId,
        ticketId: m.ticketId,
        seq: m.seq,
        admittedUntilMs: Number(m.admittedUntilMs),
      };
    }
    case TicketLeftSchema.typeName: {
      const m = unpackPayload(envelope, TicketLeftSchema);
      requireIds('TicketLeft', m.performanceId, m.ticketId);
      return { type: 'TicketLeft', performanceId: m.performanceId, ticketId: m.ticketId };
    }
    case AdmissionExpiredSchema.typeName: {
      const m = unpackPayload(envelope, AdmissionExpiredSchema);
      requireIds('AdmissionExpired', m.performanceId, m.ticketId);
      return { type: 'AdmissionExpired', performanceId: m.performanceId, ticketId: m.ticketId };
    }
    default:
      return undefined;
  }
}

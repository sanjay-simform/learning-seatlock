// WaitingRoomInput <-> protobuf for seatlock.waiting-room-commands.v1.

import { create } from '@bufbuild/protobuf';
import { AdmitTickSchema, JoinQueueSchema, LeaveQueueSchema, type Envelope } from '@seatlock/contracts';
import type { WaitingRoomInput } from '@seatlock/domain';
import { packEnvelope, unpackPayload, type EnvelopeMeta, type PackedEnvelope } from '@seatlock/messaging';
import { WaitingRoomCodecError } from './errors.js';

function requireIds(type: string, performanceId: string, ticketId?: string): void {
  if (performanceId === '' || ticketId === '') throw new WaitingRoomCodecError(`${type}: empty performanceId/ticketId`);
}

export function encodeWaitingRoomCommand(input: WaitingRoomInput, meta: EnvelopeMeta): PackedEnvelope {
  switch (input.type) {
    case 'JoinQueue':
      return packEnvelope(
        JoinQueueSchema,
        create(JoinQueueSchema, { performanceId: input.performanceId, ticketId: input.ticketId, nowMs: BigInt(input.nowMs) }),
        meta,
      );
    case 'LeaveQueue':
      return packEnvelope(
        LeaveQueueSchema,
        create(LeaveQueueSchema, { performanceId: input.performanceId, ticketId: input.ticketId }),
        meta,
      );
    case 'AdmitTick':
      return packEnvelope(
        AdmitTickSchema,
        create(AdmitTickSchema, {
          performanceId: input.performanceId,
          nowMs: BigInt(input.nowMs),
          capacity: input.capacity,
          batchSize: input.batchSize,
          admissionTtlMs: BigInt(input.admissionTtlMs),
        }),
        meta,
      );
  }
}

/** undefined ONLY for an unknown envelope type (forward compat). THROWS WaitingRoomCodecError on
 *  a known type with an empty id: the host must never silently drop a command. */
export function decodeWaitingRoomCommand(envelope: Envelope): WaitingRoomInput | undefined {
  switch (envelope.type) {
    case JoinQueueSchema.typeName: {
      const m = unpackPayload(envelope, JoinQueueSchema);
      requireIds('JoinQueue', m.performanceId, m.ticketId);
      return { type: 'JoinQueue', performanceId: m.performanceId, ticketId: m.ticketId, nowMs: Number(m.nowMs) };
    }
    case LeaveQueueSchema.typeName: {
      const m = unpackPayload(envelope, LeaveQueueSchema);
      requireIds('LeaveQueue', m.performanceId, m.ticketId);
      return { type: 'LeaveQueue', performanceId: m.performanceId, ticketId: m.ticketId };
    }
    case AdmitTickSchema.typeName: {
      const m = unpackPayload(envelope, AdmitTickSchema);
      requireIds('AdmitTick', m.performanceId);
      return {
        type: 'AdmitTick',
        performanceId: m.performanceId,
        nowMs: Number(m.nowMs),
        capacity: m.capacity,
        batchSize: m.batchSize,
        admissionTtlMs: Number(m.admissionTtlMs),
      };
    }
    default:
      return undefined;
  }
}

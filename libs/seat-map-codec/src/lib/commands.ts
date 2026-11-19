// Domain Command <-> protobuf, both directions. api-gateway encodes; seat-writer
// decodes. See .claude/rules/conventions.md#nx-tags for why this adapter — not
// libs/domain — is where wire and domain types meet.

import { create } from '@bufbuild/protobuf';
import {
  CancelPerformanceSchema,
  ConfirmReservationSchema,
  ExpireHoldSchema, HoldSeatsSchema, SeedPerformanceSchema,
  type Envelope,
} from '@seatlock/contracts';
import type { Command } from '@seatlock/domain';
import { packEnvelope, unpackPayload, type EnvelopeMeta, type PackedEnvelope } from '@seatlock/messaging';

/** The idempotency_key carried on a HoldSeats envelope, or undefined for any
 *  other command type (SeedPerformance has none -- decide() already rejects a
 *  re-seed deterministically, no dedupe needed there). */
export function idempotencyKeyForHoldSeats(envelope: Envelope): string | undefined {
  if (envelope.type !== HoldSeatsSchema.typeName) return undefined;
  const msg = unpackPayload(envelope, HoldSeatsSchema);
  return msg.idempotencyKey;
}

export function encodeCommand(command: Command, meta: EnvelopeMeta): PackedEnvelope {
  switch (command.type) {
    case 'SeedPerformance':
      return packEnvelope(
        SeedPerformanceSchema,
        create(SeedPerformanceSchema, {
          performanceId: command.performanceId,
          seats: command.seats.map((s) => ({ seatId: s.seatId, section: s.section, priceTierId: s.priceTierId })),
          requestedAtMs: BigInt(command.requestedAtMs),
        }),
        meta,
      );
    case 'HoldSeats':
      return packEnvelope(
        HoldSeatsSchema,
        create(HoldSeatsSchema, {
          performanceId: command.performanceId,
          seatIds: [...command.seatIds],
          holdId: command.holdId,
          idempotencyKey: command.idempotencyKey ?? command.holdId,
          requestedAtMs: BigInt(command.requestedAtMs),
          ttlSeconds: command.ttlSeconds ?? 0,
        }),
        meta,
      );
    case 'ExpireHold':
      return packEnvelope(
        ExpireHoldSchema,
        create(ExpireHoldSchema, {
          performanceId: command.performanceId,
          holdId: command.holdId,
          nowMs: BigInt(command.nowMs),
        }),
        meta,
      );
    case 'ConfirmReservation':
      return packEnvelope(
        ConfirmReservationSchema,
        create(ConfirmReservationSchema, {
          performanceId: command.performanceId,
          holdId: command.holdId,
          requestedAtMs: BigInt(command.nowMs),
        }),
        meta,
      );
    case 'CancelPerformance':
      return packEnvelope(
        CancelPerformanceSchema,
        create(CancelPerformanceSchema, {
          performanceId: command.performanceId,
          requestedAtMs: BigInt(command.requestedAtMs),
        }),
        meta,
      );
  }
}

/** Returns undefined for a type this codec doesn't know — callers should log and
 *  skip rather than throw (an unknown type is not this consumer's problem). */
export function decodeCommand(envelope: Envelope): Command | undefined {
  switch (envelope.type) {
    case SeedPerformanceSchema.typeName: {
      const msg = unpackPayload(envelope, SeedPerformanceSchema);
      return {
        type: 'SeedPerformance',
        performanceId: msg.performanceId,
        seats: msg.seats.map((s) => ({ seatId: s.seatId, section: s.section, priceTierId: s.priceTierId })),
        requestedAtMs: Number(msg.requestedAtMs),
      };
    }
    case HoldSeatsSchema.typeName: {
      const msg = unpackPayload(envelope, HoldSeatsSchema);
      return {
        type: 'HoldSeats',
        performanceId: msg.performanceId,
        seatIds: msg.seatIds,
        holdId: msg.holdId,
        requestedAtMs: Number(msg.requestedAtMs),
        ...(msg.ttlSeconds > 0 ? { ttlSeconds: msg.ttlSeconds } : {}),
      };
    }
    case ExpireHoldSchema.typeName: {
      const msg = unpackPayload(envelope, ExpireHoldSchema);
      return { type: 'ExpireHold', performanceId: msg.performanceId, holdId: msg.holdId, nowMs: Number(msg.nowMs) };
    }
    case ConfirmReservationSchema.typeName: {
      const msg = unpackPayload(envelope, ConfirmReservationSchema);
      return {
        type: 'ConfirmReservation',
        performanceId: msg.performanceId,
        holdId: msg.holdId,
        nowMs: Number(msg.requestedAtMs),
      };
    }
    case CancelPerformanceSchema.typeName: {
      const msg = unpackPayload(envelope, CancelPerformanceSchema);
      return { type: 'CancelPerformance', performanceId: msg.performanceId, requestedAtMs: Number(msg.requestedAtMs) };
    }
    default:
      return undefined;
  }
}

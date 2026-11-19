// Domain DomainEvent <-> protobuf, both directions. seat-writer encodes (and also
// decodes, to replay its own event log on restore — see event-sourcing.md);
// projector and realtime-gateway decode only.

import { create } from '@bufbuild/protobuf';
import {
  HoldConfirmRejectedSchema,
  HoldExpiredSchema,
  HoldExpireRejectedSchema,
  PerformanceCancelledSchema,
  PerformanceSeedRejectedSchema,
  PerformanceSeededSchema,
  ReservationConfirmedSchema,
  SeatsHeldRejectedSchema,
  SeatsHeldSchema,
  type Envelope,
} from '@seatlock/contracts';
import type { DomainEvent } from '@seatlock/domain';
import { packEnvelope, unpackPayload, type EnvelopeMeta, type PackedEnvelope } from '@seatlock/messaging';
import { reasonFromWire, reasonToWire } from './reason.js';

export function encodeEvent(event: DomainEvent, meta: EnvelopeMeta): PackedEnvelope {
  switch (event.type) {
    case 'PerformanceSeeded':
      return packEnvelope(
        PerformanceSeededSchema,
        create(PerformanceSeededSchema, {
          performanceId: event.performanceId,
          seats: event.seats.map((s) => ({ seatId: s.seatId, section: s.section, priceTierId: s.priceTierId })),
        }),
        meta,
      );
    case 'PerformanceSeedRejected':
      return packEnvelope(
        PerformanceSeedRejectedSchema,
        create(PerformanceSeedRejectedSchema, {
          performanceId: event.performanceId,
          reason: reasonToWire(event.reason),
        }),
        meta,
      );
    case 'SeatsHeld':
      return packEnvelope(
        SeatsHeldSchema,
        create(SeatsHeldSchema, {
          performanceId: event.performanceId,
          seatIds: [...event.seatIds],
          holdId: event.holdId,
          heldAtMs: BigInt(event.heldAtMs),
          expiresAtMs: BigInt(event.expiresAtMs ?? 0),
        }),
        meta,
      );
    case 'HoldExpired':
      return packEnvelope(
        HoldExpiredSchema,
        create(HoldExpiredSchema, { performanceId: event.performanceId, seatIds: [...event.seatIds], holdId: event.holdId }),
        meta,
      );
    case 'HoldExpireRejected':
      return packEnvelope(
        HoldExpireRejectedSchema,
        create(HoldExpireRejectedSchema, {
          performanceId: event.performanceId,
          holdId: event.holdId,
          reason: reasonToWire(event.reason),
        }),
        meta,
      );
    case 'SeatsHeldRejected':
      return packEnvelope(
        SeatsHeldRejectedSchema,
        create(SeatsHeldRejectedSchema, {
          performanceId: event.performanceId,
          seatIds: [...event.seatIds],
          holdId: event.holdId,
          reason: reasonToWire(event.reason),
        }),
        meta,
      );
    case 'ReservationConfirmed':
      return packEnvelope(
        ReservationConfirmedSchema,
        create(ReservationConfirmedSchema, {
          performanceId: event.performanceId,
          seatIds: [...event.seatIds],
          holdId: event.holdId,
        }),
        meta,
      );
    case 'HoldConfirmRejected':
      return packEnvelope(
        HoldConfirmRejectedSchema,
        create(HoldConfirmRejectedSchema, {
          performanceId: event.performanceId,
          holdId: event.holdId,
          reason: reasonToWire(event.reason),
        }),
        meta,
      );
    case 'PerformanceCancelled':
      return packEnvelope(
        PerformanceCancelledSchema,
        create(PerformanceCancelledSchema, { performanceId: event.performanceId, seatIds: [...event.seatIds] }),
        meta,
      );
  }
}

/** Returns undefined for an unrecognized type or an unrecognized wire enum value
 *  (e.g. a reason added by a newer producer) — callers should skip, not throw:
 *  a forward-compatible consumer must tolerate fields it doesn't understand yet. */
export function decodeEvent(envelope: Envelope): DomainEvent | undefined {
  switch (envelope.type) {
    case PerformanceSeededSchema.typeName: {
      const msg = unpackPayload(envelope, PerformanceSeededSchema);
      return {
        type: 'PerformanceSeeded',
        performanceId: msg.performanceId,
        seats: msg.seats.map((s) => ({ seatId: s.seatId, section: s.section, priceTierId: s.priceTierId })),
      };
    }
    case PerformanceSeedRejectedSchema.typeName: {
      const msg = unpackPayload(envelope, PerformanceSeedRejectedSchema);
      const reason = reasonFromWire(msg.reason);
      if (!reason) return undefined;
      return { type: 'PerformanceSeedRejected', performanceId: msg.performanceId, reason };
    }
    case SeatsHeldSchema.typeName: {
      const msg = unpackPayload(envelope, SeatsHeldSchema);
      return {
        type: 'SeatsHeld',
        performanceId: msg.performanceId,
        seatIds: msg.seatIds,
        holdId: msg.holdId,
        heldAtMs: Number(msg.heldAtMs),
        ...(msg.expiresAtMs > 0n ? { expiresAtMs: Number(msg.expiresAtMs) } : {}),
      };
    }
    case HoldExpiredSchema.typeName: {
      const msg = unpackPayload(envelope, HoldExpiredSchema);
      return { type: 'HoldExpired', performanceId: msg.performanceId, seatIds: msg.seatIds, holdId: msg.holdId };
    }
    case HoldExpireRejectedSchema.typeName: {
      const msg = unpackPayload(envelope, HoldExpireRejectedSchema);
      const reason = reasonFromWire(msg.reason);
      if (!reason) return undefined;
      return { type: 'HoldExpireRejected', performanceId: msg.performanceId, holdId: msg.holdId, reason };
    }
    case SeatsHeldRejectedSchema.typeName: {
      const msg = unpackPayload(envelope, SeatsHeldRejectedSchema);
      const reason = reasonFromWire(msg.reason);
      if (!reason) return undefined;
      return {
        type: 'SeatsHeldRejected',
        performanceId: msg.performanceId,
        seatIds: msg.seatIds,
        holdId: msg.holdId,
        reason,
      };
    }
    case ReservationConfirmedSchema.typeName: {
      const msg = unpackPayload(envelope, ReservationConfirmedSchema);
      return { type: 'ReservationConfirmed', performanceId: msg.performanceId, seatIds: msg.seatIds, holdId: msg.holdId };
    }
    case HoldConfirmRejectedSchema.typeName: {
      const msg = unpackPayload(envelope, HoldConfirmRejectedSchema);
      // Never skipped: the saga refunds a PAID order on this fact, so dropping it would strand the
      // charge. HOLD_NOT_FOUND is the only reason emitted today; an unknown/unspecified one maps to it.
      const reason = reasonFromWire(msg.reason) ?? 'HOLD_NOT_FOUND';
      return { type: 'HoldConfirmRejected', performanceId: msg.performanceId, holdId: msg.holdId, reason };
    }
    case PerformanceCancelledSchema.typeName: {
      const msg = unpackPayload(envelope, PerformanceCancelledSchema);
      return { type: 'PerformanceCancelled', performanceId: msg.performanceId, seatIds: msg.seatIds };
    }
    default:
      return undefined;
  }
}

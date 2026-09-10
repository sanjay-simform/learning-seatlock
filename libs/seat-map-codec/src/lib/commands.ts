// Domain Command <-> protobuf, both directions. api-gateway encodes; seat-writer
// decodes. See .claude/rules/conventions.md#nx-tags for why this adapter — not
// libs/domain — is where wire and domain types meet.

import { create } from '@bufbuild/protobuf';
import { HoldSeatsSchema, SeedPerformanceSchema, type Envelope } from '@seatlock/contracts';
import type { Command } from '@seatlock/domain';
import { packEnvelope, unpackPayload, type EnvelopeMeta, type PackedEnvelope } from '@seatlock/messaging';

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
          idempotencyKey: command.holdId, // Phase 1: no dedicated key yet, see roadmap Phase 2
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
      };
    }
    default:
      return undefined;
  }
}

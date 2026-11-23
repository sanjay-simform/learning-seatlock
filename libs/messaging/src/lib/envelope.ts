// Envelope pack/unpack. See .claude/rules/messaging.md#message-envelope. Wraps a
// Command or Event protobuf message with eventId/correlationId/causationId/type,
// and mirrors those as Kafka string headers so a consumer can route/log without
// deserializing the payload.

import { create, fromBinary, toBinary, type Message } from '@bufbuild/protobuf';
import type { GenMessage } from '@bufbuild/protobuf/codegenv2';
import { EnvelopeSchema, type Envelope } from '@seatlock/contracts';
import { newId } from '@seatlock/logging';

export interface EnvelopeMeta {
  readonly correlationId: string;
  readonly causationId: string;
}

/** packEnvelope input: causationId may be omitted for a root message, then it defaults to the envelope's own eventId. */
export type PackMeta = Omit<EnvelopeMeta, 'causationId'> & { readonly causationId?: string };

export interface PackedEnvelope {
  readonly bytes: Uint8Array;
  readonly eventId: string;
  readonly headers: Record<string, string>;
}

export function packEnvelope<T extends Message>(
  schema: GenMessage<T>,
  message: T,
  meta: PackMeta,
): PackedEnvelope {
  const eventId = newId();
  const causationId = meta.causationId ?? eventId;
  const envelope = create(EnvelopeSchema, {
    eventId,
    correlationId: meta.correlationId,
    causationId,
    occurredAtMs: BigInt(Date.now()),
    type: schema.typeName,
    payload: toBinary(schema, message),
  });
  return {
    bytes: toBinary(EnvelopeSchema, envelope),
    eventId,
    headers: {
      eventId,
      correlationId: meta.correlationId,
      causationId,
      type: schema.typeName,
    },
  };
}

export function unpackEnvelope(bytes: Uint8Array): Envelope {
  return fromBinary(EnvelopeSchema, bytes);
}

/** Decode an envelope's payload as `schema`. Caller must know the expected type —
 *  compare `envelope.type` against `schema.typeName` first if more than one type
 *  can appear on the topic. */
export function unpackPayload<T extends Message>(envelope: Envelope, schema: GenMessage<T>): T {
  return fromBinary(schema, envelope.payload);
}

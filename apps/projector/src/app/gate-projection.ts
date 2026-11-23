// Gate reconciliation read model: scans.v1 facts -> Redis, on its own group (seatlock.projector.gate-redis).
//
// NO accumulating counters: a redelivery must be a no-op. Every scan is stored under its identity
// `gateId#deviceSeq`; accepted entries per ticket likewise, and counts are derived at read time.
// One Lua script per fact (atomic), commutative + idempotent, so the result is independent of
// arrival order and redelivery -- the same semantics as the domain fold (`applyScan`).

import type { Message, Redis } from '@seatlock/messaging';
import { gateDuplicatesKey, gateEnteredKey, gateScansKey, gateTicketKey, unpackEnvelope } from '@seatlock/messaging';
import { decodeTicketScanned } from '@seatlock/gate-codec';
import { createLogger, runWithCorrelation } from '@seatlock/logging';

const log = createLogger({ service: 'projector-gate' });

// KEYS: scans, ticket, duplicates, entered. ARGV: field, outcome, ticketId, scannedAtMs.
// scans: keep the lexicographically smallest outcome per key ('ACCEPTED' < 'REJECTED_*'), so an
// accepted scan is never masked by a conflicting rejection regardless of order.
// ticket: HSET-if-lower keeps the MIN scannedAtMs per entry key (domain fold semantics).
const APPLY = `
local cur = redis.call('HGET', KEYS[1], ARGV[1])
if (not cur) or ARGV[2] < cur then redis.call('HSET', KEYS[1], ARGV[1], ARGV[2]) end
if ARGV[2] ~= 'ACCEPTED' then return 0 end
local prior = redis.call('HGET', KEYS[2], ARGV[1])
if (not prior) or tonumber(ARGV[4]) < tonumber(prior) then redis.call('HSET', KEYS[2], ARGV[1], ARGV[4]) end
redis.call('SADD', KEYS[4], ARGV[3])
if redis.call('HLEN', KEYS[2]) >= 2 then redis.call('SADD', KEYS[3], ARGV[3]) end
return 1
`;

export function createGateProjectionHandler(redis: Redis): (message: Message) => Promise<void> {
  return async (message) => {
    if (!message.value) {
      log.warn({ offset: message.offset }, 'message with no value, skipping');
      return;
    }
    const envelope = unpackEnvelope(message.value);
    const fact = decodeTicketScanned(envelope); // throws GateCodecError on a bad known type: loud, not skipped
    if (!fact) {
      log.warn({ type: envelope.type }, 'unrecognized scan type, skipping');
      return;
    }
    await runWithCorrelation({ correlationId: envelope.correlationId, causationId: envelope.eventId }, async () => {
      await redis.eval(
        APPLY,
        4,
        gateScansKey(fact.performanceId),
        gateTicketKey(fact.performanceId, fact.ticketId),
        gateDuplicatesKey(fact.performanceId),
        gateEnteredKey(fact.performanceId),
        `${fact.gateId}#${fact.deviceSeq}`,
        fact.outcome,
        fact.ticketId,
        String(fact.scannedAtMs),
      );
      log.info({ performanceId: fact.performanceId, outcome: fact.outcome }, 'projected (gate)');
    });
  };
}

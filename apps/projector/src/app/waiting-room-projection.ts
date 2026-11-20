// Waiting-room read model: waiting-room.v1 facts -> Redis zset `wr:<perf>:queue` (WAITING tickets,
// score = seq) + hash `wr:ticket:<perf>:<ticket>`, on its own group
// (seatlock.projector.waiting-room-redis) so it can be dropped and rebuilt independently.
//
// Unlike orders, each fact is applied by ONE Lua script (atomic) with a status-rank guard:
// WAITING(1) < ADMITTED(2) < LEFT/EXPIRED(3, terminal). A fact never moves a ticket backwards or
// overwrites a terminal status, so duplicates and stale deliveries leave the end state unchanged.

import type { WaitingRoomEvent } from '@seatlock/domain';
import type { Message, Redis } from '@seatlock/messaging';
import { unpackEnvelope, waitingRoomQueueKey, waitingRoomTicketKey } from '@seatlock/messaging';
import { decodeWaitingRoomEvent } from '@seatlock/waiting-room-codec';
import { createLogger, runWithCorrelation } from '@seatlock/logging';

const log = createLogger({ service: 'projector-waiting-room' });

// KEYS: queue, ticket. ARGV: ticketId, status, seq, extraField, extraValue.
// Applies only when the new status outranks the current one (missing = rank 0).
const APPLY = `
local rank = { WAITING = 1, ADMITTED = 2, LEFT = 3, EXPIRED = 3 }
local cur = redis.call('HGET', KEYS[2], 'status')
if cur and rank[cur] >= rank[ARGV[2]] then return 0 end
if ARGV[2] == 'WAITING' then redis.call('ZADD', KEYS[1], tonumber(ARGV[3]), ARGV[1])
else redis.call('ZREM', KEYS[1], ARGV[1]) end
redis.call('HSET', KEYS[2], 'status', ARGV[2])
if ARGV[3] ~= '' then redis.call('HSET', KEYS[2], 'seq', ARGV[3]) end
if ARGV[4] ~= '' then redis.call('HSET', KEYS[2], ARGV[4], ARGV[5]) end
return 1
`;

function args(event: WaitingRoomEvent): [status: string, seq: string, field: string, value: string] {
  switch (event.type) {
    case 'QueueJoined':
      return ['WAITING', String(event.seq), 'joinedAtMs', String(event.joinedAtMs)];
    case 'TicketAdmitted':
      return ['ADMITTED', String(event.seq), 'admittedUntilMs', String(event.admittedUntilMs)];
    case 'TicketLeft':
      return ['LEFT', '', '', ''];
    case 'AdmissionExpired':
      return ['EXPIRED', '', '', ''];
  }
}

export function createWaitingRoomProjectionHandler(redis: Redis): (message: Message) => Promise<void> {
  return async (message) => {
    if (!message.value) {
      log.warn({ offset: message.offset }, 'message with no value, skipping');
      return;
    }
    const envelope = unpackEnvelope(message.value);
    const event = decodeWaitingRoomEvent(envelope); // throws WaitingRoomCodecError on a bad known type: loud, not skipped
    if (!event) {
      log.warn({ type: envelope.type }, 'unrecognized waiting-room event type, skipping');
      return;
    }
    await runWithCorrelation({ correlationId: envelope.correlationId, causationId: envelope.eventId }, async () => {
      const [status, seq, field, value] = args(event);
      const applied = await redis.eval(
        APPLY,
        2,
        waitingRoomQueueKey(event.performanceId),
        waitingRoomTicketKey(event.performanceId, event.ticketId),
        event.ticketId,
        status,
        seq,
        field,
        value,
      );
      log.info({ eventType: event.type, performanceId: event.performanceId, applied: applied === 1 }, 'projected (waiting-room)');
    });
  };
}

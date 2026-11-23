#!/usr/bin/env -S pnpm exec tsx
// Ground-truth tally of one performance's seat outcomes straight from seatlock.events.v1
// (the source of truth, not the read model). Used by the oversell proof.
//   tally-events.ts <performanceId> [expectedOutcomes] [timeoutMs=30000]
// Polls until held+rejected >= expectedOutcomes (if given), prints JSON, exits 1 on oversell
// (a seat with >1 SeatsHeld and no HoldExpired between) or on timeout.
import { decodeEvent } from '@seatlock/seat-map-codec';
import { EVENTS_TOPIC, DEV_PARTITION_COUNT, partitionForKey, replayPartitionToEnd, unpackEnvelope } from '@seatlock/messaging';

const [performanceId, expectedArg, timeoutArg] = process.argv.slice(2);
if (!performanceId) {
  console.error('usage: tally-events.ts <performanceId> [expectedOutcomes] [timeoutMs]');
  process.exit(2);
}
const expected = expectedArg ? Number(expectedArg) : 0;
const deadline = Date.now() + Number(timeoutArg ?? 30_000);
const brokers = process.env['KAFKA_BROKERS'] ?? 'localhost:19092';
const partition = partitionForKey(performanceId, DEV_PARTITION_COUNT);

async function tally() {
  const heldBy = new Map<string, string>(); // seatId -> holdId currently holding it
  let held = 0;
  let rejected = 0;
  const reasons: Record<string, number> = {};
  const oversold: string[] = [];
  await replayPartitionToEnd({
    brokers,
    topic: EVENTS_TOPIC,
    partition,
    fromOffset: 0,
    onMessage: (m) => {
      if (!m.value) return;
      const e = decodeEvent(unpackEnvelope(m.value));
      if (!e || !('performanceId' in e) || e.performanceId !== performanceId) return;
      if (e.type === 'SeatsHeld') {
        held++;
        for (const s of e.seatIds) {
          if (heldBy.has(s)) oversold.push(s);
          heldBy.set(s, e.holdId);
        }
      } else if (e.type === 'SeatsHeldRejected') {
        rejected++;
        reasons[e.reason] = (reasons[e.reason] ?? 0) + 1;
      } else if (e.type === 'HoldExpired') {
        for (const s of e.seatIds) if (heldBy.get(s) === e.holdId) heldBy.delete(s);
      }
    },
  });
  return { performanceId, held, rejected, reasons, oversold, seatsHeldNow: heldBy.size };
}

for (;;) {
  const r = await tally();
  if (r.held + r.rejected >= expected || Date.now() > deadline) {
    console.log(JSON.stringify(r));
    process.exit(r.oversold.length > 0 || r.held + r.rejected < expected ? 1 : 0);
  }
  await new Promise((res) => setTimeout(res, 500));
}

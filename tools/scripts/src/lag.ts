#!/usr/bin/env -S pnpm exec tsx
// Prints per-partition + total consumer-group lag against seatlock.events.v1.
// See .claude/rules/infra.md -- debugging surface is ./x scripts, not an
// observability stack. No group argument -> both projections (Postgres and
// Redis have run on independent groups since Phase 3 -- see
// docs/specs/phase-3-independent-projections.md), so a bare `./x lag` stays a
// single at-a-glance health check instead of defaulting to a stale group name.
import { getConsumerLag, EVENTS_TOPIC, consumerGroup } from '@seatlock/messaging';

const brokers = process.env['KAFKA_BROKERS'] ?? 'localhost:19092';
const requestedGroup = process.argv[2];

const groups = requestedGroup
  ? [requestedGroup]
  : [consumerGroup('projector', 'seatmap-postgres'), consumerGroup('projector', 'seatmap-redis')];

for (const groupId of groups) {
  const { partitions, total } = await getConsumerLag({ brokers, groupId, topic: EVENTS_TOPIC });

  console.log(`group: ${groupId}  topic: ${EVENTS_TOPIC}`);
  console.log('partition  high-watermark  committed  lag');
  for (const p of partitions) {
    console.log(
      `${String(p.partition).padStart(9)}  ${String(p.highWaterMarkOffset).padStart(14)}  ${String(p.committedOffset).padStart(9)}  ${p.lag}`,
    );
  }
  console.log(`total lag: ${total}`);
  console.log();
}

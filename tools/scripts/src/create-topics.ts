#!/usr/bin/env -S pnpm exec tsx
// Idempotent: safe to run every time ./x up starts infra. See
// .claude/rules/messaging.md#topic-naming.
import { ensureTopics } from '@seatlock/messaging';

const brokers = process.env['KAFKA_BROKERS'] ?? 'localhost:19092';

await ensureTopics({ brokers });
console.log(`topics ensured on ${brokers}: seatlock.commands.v1, seatlock.events.v1, seatlock.snapshots.v1, seatlock.saga.v1, seatlock.saga-commands.v1`);

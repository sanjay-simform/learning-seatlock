// Integration-test-only helpers. Every topic-key uses a TEST_RUN_ID prefix per
// .claude/rules/testing.md's isolation rule -- runs never collide, cleanup is a
// prefix drop (there is nothing to clean up here: we reuse the real compacted
// snapshots.v1 / events.v1 topics but scope every performanceId/partition pair
// to this run via the key prefix baked into performanceId itself).

import { randomUUID } from 'node:crypto';

// One id per test file (module registry): topic names derived from it must be stable within the file.
const RUN_ID = process.env['TEST_RUN_ID'] ?? `local-${randomUUID().slice(0, 8)}`;

export function testRunId(): string {
  return RUN_ID;
}

/** Private events + snapshots topics for this file's run. The shared dev topics accumulate load-test history
 *  (snapshots.v1 partition 0 was 527MB), so restore on them takes minutes and the specs time out (Phase 9).
 *  The writer under test gets them via SEAT_WRITER_EVENTS_TOPIC / SEAT_WRITER_SNAPSHOTS_TOPIC. The commands
 *  topic stays shared (like the saga e2e), so these specs need the developer's own writer stopped. */
export function runTopics(): { events: string; snapshots: string } {
  return { events: `seatlock.events.test.${RUN_ID}`, snapshots: `seatlock.snapshots.test.${RUN_ID}` };
}

export function brokers(): string {
  return process.env['KAFKA_BROKERS'] ?? 'localhost:19092';
}

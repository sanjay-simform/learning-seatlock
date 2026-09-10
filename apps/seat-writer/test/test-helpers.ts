// Integration-test-only helpers. Every topic-key uses a TEST_RUN_ID prefix per
// .claude/rules/testing.md's isolation rule -- runs never collide, cleanup is a
// prefix drop (there is nothing to clean up here: we reuse the real compacted
// snapshots.v1 / events.v1 topics but scope every performanceId/partition pair
// to this run via the key prefix baked into performanceId itself).

import { randomUUID } from 'node:crypto';

export function testRunId(): string {
  return process.env['TEST_RUN_ID'] ?? `local-${randomUUID().slice(0, 8)}`;
}

export function brokers(): string {
  return process.env['KAFKA_BROKERS'] ?? 'localhost:19092';
}

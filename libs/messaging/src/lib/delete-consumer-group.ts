// Rebuild-from-zero primitive: deleting a group's committed offsets makes the
// next consumer using that group id start from `auto.offset.reset` (this
// project always sets 'earliest'), i.e. a full replay -- see
// .claude/rules/event-sourcing.md#replay--rebuild and
// docs/specs/phase-3-independent-projections.md. A dedicated `./x replay
// <group>` CLI wrapping this is deliberately out of scope for now.

import type { DeleteGroupsResult } from '@confluentinc/kafka-javascript';
import { AdminClient } from './confluent-kafka.js';

function attemptDelete(brokers: string, groupId: string): Promise<void> {
  const admin = AdminClient.create({ 'bootstrap.servers': brokers });
  return new Promise((resolve, reject) => {
    admin.deleteGroups([groupId], (err, result: DeleteGroupsResult[]) => {
      admin.disconnect();
      if (err) {
        reject(err);
        return;
      }
      const outcome = result[0];
      if (outcome?.error) {
        reject(outcome.error);
        return;
      }
      resolve();
    });
  });
}

/** The broker only allows deleting a group once it has no active members --
 *  after a crash (not a graceful LeaveGroup), that takes up to the group's
 *  session.timeout.ms to become true, so this retries instead of requiring
 *  the caller to guess when it's safe. Found by actually running this: a
 *  SIGKILLed consumer's group briefly answers "group is not empty." */
export async function deleteConsumerGroup(brokers: string, groupId: string, timeoutMs = 15_000): Promise<void> {
  const start = Date.now();
  let lastError: unknown;
  while (Date.now() - start < timeoutMs) {
    try {
      await attemptDelete(brokers, groupId);
      return;
    } catch (err) {
      lastError = err;
      await new Promise((resolve) => setTimeout(resolve, 500));
    }
  }
  throw lastError;
}

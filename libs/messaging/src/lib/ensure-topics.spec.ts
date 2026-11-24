import { describe, expect, it } from 'vitest';
import { topicSpecs } from './ensure-topics.js';

describe('topicSpecs', () => {
  it('matches messaging.md: events/saga/waiting-room infinite, commands/saga-commands/waiting-room-commands 7d, snapshots compacted and rolled/cleaned early, equal partitions', () => {
    expect(topicSpecs(6)).toEqual([
      { topic: 'seatlock.commands.v1', num_partitions: 6, replication_factor: 1, config: { 'retention.ms': '604800000' } },
      { topic: 'seatlock.events.v1', num_partitions: 6, replication_factor: 1, config: { 'retention.ms': '-1' } },
      { topic: 'seatlock.snapshots.v1', num_partitions: 6, replication_factor: 1, config: { 'cleanup.policy': 'compact', 'segment.ms': '300000', 'min.cleanable.dirty.ratio': '0.1' } },
      { topic: 'seatlock.saga.v1', num_partitions: 6, replication_factor: 1, config: { 'retention.ms': '-1' } },
      { topic: 'seatlock.saga-commands.v1', num_partitions: 6, replication_factor: 1, config: { 'retention.ms': '604800000' } },
      { topic: 'seatlock.waiting-room-commands.v1', num_partitions: 6, replication_factor: 1, config: { 'retention.ms': '604800000' } },
      { topic: 'seatlock.waiting-room.v1', num_partitions: 6, replication_factor: 1, config: { 'retention.ms': '-1' } },
      { topic: 'seatlock.scans.v1', num_partitions: 6, replication_factor: 1, config: { 'retention.ms': '-1' } },
    ]);
  });
});

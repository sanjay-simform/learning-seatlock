// Single source of truth for topic names and partition counts. See
// .claude/rules/messaging.md#topic-naming — commands/events/snapshots partition
// counts must match (the writer's state is keyed per-partition).

export const COMMANDS_TOPIC = 'seatlock.commands.v1';
export const EVENTS_TOPIC = 'seatlock.events.v1';
export const SNAPSHOTS_TOPIC = 'seatlock.snapshots.v1'; // introduced in Phase 2

export const SAGA_TOPIC = 'seatlock.saga.v1'; // checkout saga facts (Phase 5)
export const SAGA_COMMANDS_TOPIC = 'seatlock.saga-commands.v1'; // saga inputs (Phase 5)

export const WAITING_ROOM_TOPIC = 'seatlock.waiting-room.v1'; // waiting-room facts (Phase 6)
export const WAITING_ROOM_COMMANDS_TOPIC = 'seatlock.waiting-room-commands.v1'; // waiting-room inputs (Phase 6)

export const SCANS_TOPIC = 'seatlock.scans.v1'; // gate scan facts (Phase 8)

export const DEV_PARTITION_COUNT = 6;

export function consumerGroup(service: string, purpose: string): string {
  return `seatlock.${service}.${purpose}`;
}

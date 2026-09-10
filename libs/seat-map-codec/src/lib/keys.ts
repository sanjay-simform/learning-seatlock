// Every command/event in this aggregate partitions on performanceId — see
// .claude/rules/messaging.md#topic-naming. One place to get this right.

import type { Command, DomainEvent } from '@seatlock/domain';

export function keyForCommand(command: Command): string {
  return command.performanceId;
}

export function keyForEvent(event: DomainEvent): string {
  return event.performanceId;
}

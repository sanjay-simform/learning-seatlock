// Saga commands/events partition on performanceId, like the seat-map aggregate.
import type { SagaCommand } from './commands.js';
import type { SagaEvent } from '@seatlock/domain';

export function keyForSagaCommand(command: SagaCommand): string {
  return command.performanceId;
}

export function keyForSagaEvent(event: SagaEvent): string {
  return event.performanceId;
}

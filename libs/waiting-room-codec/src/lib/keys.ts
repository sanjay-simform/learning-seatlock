// Waiting-room commands/events partition on performanceId, like the seat-map aggregate.
import type { WaitingRoomEvent, WaitingRoomInput } from '@seatlock/domain';

export function keyForWaitingRoomCommand(command: WaitingRoomInput): string {
  return command.performanceId;
}

export function keyForWaitingRoomEvent(event: WaitingRoomEvent): string {
  return event.performanceId;
}

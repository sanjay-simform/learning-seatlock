import { apply, decide, initialWaitingRoomState } from './waiting-room.aggregate.js';
import type { Machine } from '../../testing/machine-spec.js';
import type { WaitingRoomEvent, WaitingRoomInput, WaitingRoomState } from './types.js';

export const waitingRoomMachine: Machine<WaitingRoomState, WaitingRoomInput, WaitingRoomEvent> = {
  initial: initialWaitingRoomState,
  decide,
  apply,
};

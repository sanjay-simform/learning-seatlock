import { apply, decide, initialSeatMapState } from './seat-map.aggregate.js';
import type { Machine } from '../../testing/machine-spec.js';
import type { Command, DomainEvent, SeatMapState } from './types.js';

export const seatMapMachine: Machine<SeatMapState, Command, DomainEvent> = {
  initial: initialSeatMapState,
  decide,
  apply,
};

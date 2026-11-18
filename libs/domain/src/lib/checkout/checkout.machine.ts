import { apply, decide, initialSagaState } from './checkout.aggregate.js';
import type { Machine } from '../../testing/machine-spec.js';
import type { SagaEvent, SagaInput, SagaState } from './types.js';

export const checkoutMachine: Machine<SagaState, SagaInput, SagaEvent> = {
  initial: initialSagaState,
  decide,
  apply,
};

// Generic given/when helper for aggregate specs. Every aggregate in this project
// (seat-map, and later the saga/waiting-room aggregates) exposes the same shape —
// {initial, decide, apply} — so one helper covers all of them. See
// .claude/rules/testing.md#1-aggregate-specs.
//
// Usage: specFor(seatMapMachine).given([seeded, held]).when(holdCmd) -> DomainEvent[]

export interface Machine<S, C, E> {
  readonly initial: S;
  decide(state: S, command: C): readonly E[];
  apply(state: S, event: E): S;
}

export function specFor<S, C, E>(machine: Machine<S, C, E>) {
  return {
    given(events: readonly E[]) {
      const state = events.reduce(machine.apply, machine.initial);
      return {
        when(command: C): readonly E[] {
          return machine.decide(state, command);
        },
      };
    },
  };
}

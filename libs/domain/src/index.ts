export * from './lib/seat-map/types.js'; // includes seatKey — see its doc comment
export * from './lib/seat-map/seat-map.aggregate.js';
export * from './lib/seat-map/seat-map.machine.js';
// testing/machine-spec.ts is deliberately not re-exported here — it's a spec-only
// helper, imported by relative path from *.spec.ts files, not part of the runtime API.

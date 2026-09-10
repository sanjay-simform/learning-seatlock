// Correlation context, propagated via AsyncLocalStorage so call sites never have to
// thread ids through every function. See .claude/rules/architecture.md#invariants (rule 7)
// and .claude/rules/messaging.md#message-envelope.

import { AsyncLocalStorage } from 'node:async_hooks';
import { v7 as uuidv7 } from 'uuid';

export interface CorrelationContext {
  readonly correlationId: string;
  readonly causationId: string;
}

const storage = new AsyncLocalStorage<CorrelationContext>();

/** Generates a uuidv7 — sortable by time, used for every eventId/correlationId. */
export function newId(): string {
  return uuidv7();
}

/** Runs `fn` with the given correlation context bound for the duration of the call
 *  (and everything it awaits). Call this once, at the boundary where a message enters
 *  a service: an HTTP request, a Kafka message, an AMQP message. */
export function runWithCorrelation<T>(ctx: CorrelationContext, fn: () => T): T {
  return storage.run(ctx, fn);
}

/** The current correlation context, or undefined outside any runWithCorrelation call. */
export function getCorrelationContext(): CorrelationContext | undefined {
  return storage.getStore();
}

/** Starts a new causal chain: this message's own id becomes the next one's causationId. */
export function deriveCorrelation(correlationId: string, causationEventId: string): CorrelationContext {
  return { correlationId, causationId: causationEventId };
}

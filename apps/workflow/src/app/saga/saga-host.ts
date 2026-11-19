// The checkout saga's single writer (Phase 5, design §Decisions 2-4). Mirrors seat-writer's
// WriterService: per-partition in-memory state, restore-on-assignment by replaying saga.v1 from 0
// (no snapshots), inputs handled strictly serially by PartitionedCommandConsumer.
//
// Per input: decide -> APPEND facts to saga.v1 (awaited) -> fold state -> perform effects (awaited).
// Failure policy: an effect that fails after its facts are appended THROWS. The consumer treats
// that as fatal (no commit, process exits); the restart replays saga.v1 and re-emits
// pendingEffects, so an effect is never lost and half-state is never served. Every effect is
// idempotent downstream (PSP by paymentId/refundId, ConfirmReservation in seat-writer's decide).
// Duplicate inputs need no dedupe layer here: decide returns [] for them.
//
// Atomicity without Kafka transactions (blocked on the Compose broker, see task-7 report): one
// decision's facts are a GROUP -- each carries its index/total (headers) and the input's eventId
// (causationId). A crash mid-append leaves a partial group; restore folds only COMPLETE groups, so
// the redelivered input re-decides against the pre-decision state and appends a full group.
// The saga producer has no enable.idempotence, so a retry can duplicate a fact: apply must stay
// set-not-accumulate (a duplicated fact is then harmless).
// ponytail: no producer fencing -- a zombie second owner could interleave groups (same class as
// seat-writer); fence with transactional.id once the broker's inter-broker listener is fixed.

import {
  checkoutMachine,
  effectsFor,
  initialSagaState,
  pendingEffects,
  type ConfirmReservationCommand,
  type Effect,
  type OrderStatus,
  type SagaEvent,
  type SagaInput,
  type SagaState,
} from '@seatlock/domain';
import { decodeSagaCommand, type ChargeTask, type RefundTask, type SagaCommand } from '@seatlock/checkout-codec';
import { createLogger, runWithCorrelation } from '@seatlock/logging';
import { unpackEnvelope, type EnvelopeMeta, type Message } from '@seatlock/messaging';
import { decodeEvent } from '@seatlock/seat-map-codec';
import type { Envelope } from '@seatlock/contracts';

const log = createLogger({ service: 'workflow' });

export type PaymentTimeout = Extract<SagaCommand, { type: 'PaymentTimeoutElapsed' }>;

/** One replayed saga.v1 record: the fact plus its decision-group position. */
export interface SagaFact {
  readonly event: SagaEvent;
  /** correlationId + THIS fact's eventId (as causation for effects re-emitted from it). */
  readonly meta: EnvelopeMeta;
  /** The deciding input's eventId (the fact's envelope causationId): shared by one group. */
  readonly decisionId: string;
  /** 0-based position within its decision's group. */
  readonly index: number;
  /** Number of facts the decision appended. */
  readonly total: number;
}

/** Everything the host does to the outside world; fakes in saga-host.spec.ts, real ones in ports.ts. */
export interface SagaPorts {
  /** Delivers saga.v1 `partition` from offset 0 to its current end, in order. Rejects on an
   *  undecodable fact or missing/invalid group headers. */
  replaySagaLog(partition: number, onFact: (fact: SagaFact) => void): Promise<void>;
  /** Appends to saga.v1 `partition`, in order, fact i tagged index i / total events.length;
   *  resolves once all are acked. */
  appendSagaEvents(partition: number, events: readonly SagaEvent[], meta: EnvelopeMeta): Promise<void>;
  publishCharge(task: ChargeTask, meta: EnvelopeMeta): Promise<void>;
  publishRefund(task: RefundTask, meta: EnvelopeMeta): Promise<void>;
  armPaymentTimeout(timeout: PaymentTimeout, delayMs: number, meta: EnvelopeMeta): Promise<void>;
  sendConfirmReservation(cmd: ConfirmReservationCommand, meta: EnvelopeMeta): Promise<void>;
}

export interface SagaHostOptions {
  readonly eventsTopic: string;
  readonly sagaCommandsTopic: string;
  readonly paymentTimeoutMs: number;
}

export interface SagaStatus {
  readonly readyPartitions: number[];
  readonly orders: Partial<Record<OrderStatus, number>>;
}

export class SagaHost {
  private readonly states = new Map<number, SagaState>();

  constructor(
    private readonly ports: SagaPorts,
    private readonly options: SagaHostOptions,
  ) {}

  async restorePartition(partition: number): Promise<void> {
    let state = initialSagaState;
    let replayed = 0;
    let discarded = 0;
    // Each order's latest fact: re-emitted effects stay on that order's causal chain (./x trace).
    const lastMeta = new Map<string, EnvelopeMeta>();
    let group: SagaFact[] = [];
    const discard = (reason: string) => {
      if (group.length === 0) return;
      discarded += group.length;
      log.warn({ partition, reason, decisionId: group[0]?.decisionId, eventTypes: group.map((f) => f.event.type) }, 'saga restore: discarding incomplete decision');
      group = [];
    };
    await this.ports.replaySagaLog(partition, (fact) => {
      const head = group[0];
      if (fact.index === 0) {
        discard('superseded by a new decision');
      } else if (!head || fact.index !== group.length || fact.total !== head.total || fact.decisionId !== head.decisionId) {
        // A fact that does not continue the open group (e.g. a producer retry duplicate of a
        // completed group's tail): never fold it.
        discard('broken group');
        discarded++;
        log.warn({ partition, eventType: fact.event.type, index: fact.index, total: fact.total }, 'saga restore: dropping orphan fact');
        return;
      }
      group.push(fact);
      if (group.length < fact.total) return;
      for (const f of group) {
        state = checkoutMachine.apply(state, f.event);
        lastMeta.set(f.event.orderId, f.meta);
        replayed++;
      }
      group = [];
    });
    discard('trailing (crash mid-append)');
    this.states.set(partition, state);

    // Effects owed by orders still awaiting a response: lost if we crashed between append and effect.
    const owed = pendingEffects(state);
    for (const effect of owed) {
      const meta = lastMeta.get(effect.orderId);
      if (!meta) throw new Error(`saga restore: effect for order ${effect.orderId} with no fact in partition ${partition}`);
      await runWithCorrelation(meta, () => this.perform(effect, meta));
    }
    log.info({ partition, eventsReplayed: replayed, factsDiscarded: discarded, effectsReEmitted: owed.length }, 'saga partition restored');
  }

  onPartitionsRevoked(partitions: readonly number[]): void {
    for (const partition of partitions) this.states.delete(partition);
  }

  async handleMessage(message: Message): Promise<void> {
    const partition = message.partition;
    const state = this.states.get(partition);
    // The consumer only delivers assigned (= restored) partitions; anything else is a bug.
    if (!state) throw new Error(`saga: message on ${message.topic}[${partition}] but partition is not restored`);
    if (!message.value) return;
    const envelope = unpackEnvelope(message.value);
    const input = this.toInput(message.topic, envelope);
    if (!input) return;

    const meta = { correlationId: envelope.correlationId, causationId: envelope.eventId };
    await runWithCorrelation(meta, async () => {
      const events = checkoutMachine.decide(state, input);
      if (events.length === 0) return;
      await this.ports.appendSagaEvents(partition, events, meta);
      const next = events.reduce(checkoutMachine.apply, state);
      this.states.set(partition, next);
      for (const effect of effectsFor(events, next)) await this.perform(effect, meta);
      log.info({ inputType: input.type, eventTypes: events.map((e) => e.type), partition }, 'saga input processed');
    });
  }

  /** Read-only view of a restored partition's orders (undefined if not owned). */
  state(partition: number): SagaState | undefined {
    return this.states.get(partition);
  }

  status(): SagaStatus {
    const orders: Partial<Record<OrderStatus, number>> = {};
    for (const state of this.states.values()) {
      for (const order of Object.values(state)) orders[order.status] = (orders[order.status] ?? 0) + 1;
    }
    return { readyPartitions: [...this.states.keys()].sort((a, b) => a - b), orders };
  }

  private toInput(topic: string | undefined, envelope: Envelope): SagaInput | undefined {
    if (topic === this.options.sagaCommandsTopic) return decodeSagaCommand(envelope); // SagaCodecError propagates: fatal by design
    if (topic !== this.options.eventsTopic) throw new Error(`saga: message from unexpected topic ${topic}`);
    const event = decodeEvent(envelope);
    switch (event?.type) {
      case 'ReservationConfirmed':
      case 'HoldExpired':
        return { type: event.type, performanceId: event.performanceId, seatIds: event.seatIds, holdId: event.holdId };
      case 'HoldConfirmRejected':
        return { type: 'HoldConfirmRejected', performanceId: event.performanceId, holdId: event.holdId };
      case 'PerformanceCancelled':
        return { type: 'PerformanceCancelled', performanceId: event.performanceId, seatIds: event.seatIds };
      default:
        return undefined; // other seat facts are not saga inputs
    }
  }

  private perform(effect: Effect, meta: EnvelopeMeta): Promise<void> {
    const { orderId, performanceId } = effect;
    switch (effect.type) {
      case 'Charge':
        return this.ports.publishCharge(
          { orderId, performanceId, paymentToken: effect.paymentToken, amountCents: effect.amountCents },
          meta,
        );
      case 'Timeout':
        return this.ports.armPaymentTimeout(
          { type: 'PaymentTimeoutElapsed', orderId, performanceId, attempt: effect.attempt },
          this.options.paymentTimeoutMs,
          meta,
        );
      case 'Confirm':
        return this.ports.sendConfirmReservation(
          { type: 'ConfirmReservation', performanceId, holdId: effect.holdId, nowMs: Date.now() },
          meta,
        );
      case 'Refund':
        return this.ports.publishRefund({ orderId, performanceId, reason: effect.reason }, meta);
    }
  }
}

// The waiting room's single writer (Phase 6, design §Host). Same shape as SagaHost: per-partition
// in-memory state, restore = replay the facts topic from 0 (no snapshots), commands handled strictly
// serially by PartitionedCommandConsumer. Per command: decide -> append (awaited, same partition) -> fold.
// No decision groups and no effects: every fact is an independently valid transition, so a partial
// tick (some TicketAdmitted appended, then a crash) is harmless -- the redelivered tick re-decides.
//
// Ticks: a timer sends AdmitTick to this host's OWN commands topic (so admission is serialized with
// joins/leaves by the log, never decided off-log). One tick in flight per performance, cleared when
// that tick is handled (or its send fails, or the partition is revoked).
// ponytail: no producer fencing (same class as seat-writer/saga); a lost tick (consumed, never
// handled because the process died) is re-sent after restart since in-flight is process-local.

import {
  activePerformances,
  initialWaitingRoomState,
  waitingRoomMachine,
  type TicketStatus,
  type WaitingRoomState,
} from '@seatlock/domain';
import { createLogger, runWithCorrelation } from '@seatlock/logging';
import { unpackEnvelope, type Message } from '@seatlock/messaging';
import { decodeWaitingRoomCommand } from '@seatlock/waiting-room-codec';
import type { WaitingRoomPorts } from './ports.js';

const log = createLogger({ service: 'workflow' });

export interface WaitingRoomHostOptions {
  readonly capacity: number;
  readonly batchSize: number;
  readonly admissionTtlMs: number;
  readonly tickMs: number;
}

export interface WaitingRoomStatus {
  readonly readyPartitions: number[];
  readonly tickets: Partial<Record<TicketStatus, number>>;
}

const RANGES = {
  ADMISSION_TICK_MS: [1000, 50, 60_000],
  ADMISSION_BATCH: [10, 1, 1000],
  ADMISSION_CAPACITY: [100, 1, 100_000],
  ADMISSION_TTL_MS: [120_000, 1000, 3_600_000],
} as const;

function readInt(name: keyof typeof RANGES, env: NodeJS.ProcessEnv): number {
  const [dflt, min, max] = RANGES[name];
  const raw = env[name] ?? String(dflt);
  const n = Number(raw);
  if (!Number.isInteger(n) || n < min || n > max) throw new Error(`${name} must be an integer in ${min}..${max}, got "${raw}"`);
  return n;
}

/** Validated at startup (fails fast with the range in the message). */
export function readWaitingRoomOptions(env: NodeJS.ProcessEnv = process.env): WaitingRoomHostOptions {
  return {
    tickMs: readInt('ADMISSION_TICK_MS', env),
    batchSize: readInt('ADMISSION_BATCH', env),
    capacity: readInt('ADMISSION_CAPACITY', env),
    admissionTtlMs: readInt('ADMISSION_TTL_MS', env),
  };
}

export class WaitingRoomHost {
  private readonly states = new Map<number, WaitingRoomState>();
  private readonly inFlight = new Map<number, Set<string>>();
  private timer: NodeJS.Timeout | undefined;

  constructor(
    private readonly ports: WaitingRoomPorts,
    private readonly options: WaitingRoomHostOptions,
  ) {}

  async restorePartition(partition: number): Promise<void> {
    let state = initialWaitingRoomState;
    let replayed = 0;
    await this.ports.replayLog(partition, (event) => {
      state = waitingRoomMachine.apply(state, event);
      replayed++;
    });
    this.states.set(partition, state);
    this.inFlight.set(partition, new Set());
    log.info({ partition, eventsReplayed: replayed }, 'waiting-room partition restored');
  }

  onPartitionsRevoked(partitions: readonly number[]): void {
    for (const partition of partitions) {
      this.states.delete(partition);
      this.inFlight.delete(partition);
    }
  }

  async handleMessage(message: Message): Promise<void> {
    const partition = message.partition;
    const state = this.states.get(partition);
    // The consumer only delivers assigned (= restored) partitions; anything else is a bug.
    if (!state) throw new Error(`waiting-room: message on ${message.topic}[${partition}] but partition is not restored`);
    if (!message.value) return;
    const envelope = unpackEnvelope(message.value);
    const decoded = decodeWaitingRoomCommand(envelope); // WaitingRoomCodecError propagates: fatal by design
    if (!decoded) return;
    // A tick left unhandled across a restart carries a stale nowMs: admitting with it would hand out already-lapsed deadlines.
    const input = decoded.type === 'AdmitTick' ? { ...decoded, nowMs: Math.max(decoded.nowMs, Date.now()) } : decoded;
    if (input.type === 'AdmitTick') this.inFlight.get(partition)?.delete(input.performanceId);

    const meta = { correlationId: envelope.correlationId, causationId: envelope.eventId };
    await runWithCorrelation(meta, async () => {
      const events = waitingRoomMachine.decide(state, input);
      if (events.length === 0) return;
      await this.ports.appendEvents(partition, events, meta);
      this.states.set(partition, events.reduce(waitingRoomMachine.apply, state));
      log.info({ inputType: input.type, eventTypes: events.map((e) => e.type), partition }, 'waiting-room input processed');
    });
  }

  startTicking(): void {
    this.timer ??= setInterval(() => this.tick(), this.options.tickMs);
  }

  stopTicking(): void {
    clearInterval(this.timer);
    this.timer = undefined;
  }

  status(): WaitingRoomStatus {
    const tickets: Partial<Record<TicketStatus, number>> = {};
    for (const state of this.states.values()) {
      for (const queue of Object.values(state.performances)) {
        for (const t of Object.values(queue.tickets)) tickets[t.status] = (tickets[t.status] ?? 0) + 1;
      }
    }
    return { readyPartitions: [...this.states.keys()].sort((a, b) => a - b), tickets };
  }

  private tick(): void {
    const { capacity, batchSize, admissionTtlMs } = this.options;
    for (const [partition, state] of this.states) {
      const flying = this.inFlight.get(partition);
      if (!flying) continue;
      for (const performanceId of activePerformances(state)) {
        if (flying.has(performanceId)) continue;
        flying.add(performanceId);
        this.ports
          .sendTick({ type: 'AdmitTick', performanceId, nowMs: Date.now(), capacity, batchSize, admissionTtlMs }, partition)
          .catch((err: unknown) => {
            flying.delete(performanceId); // retried by the next interval
            log.error({ err, partition, performanceId }, 'waiting-room tick send failed');
          });
      }
    }
  }
}

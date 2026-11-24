// Coalesced offset commits, shared by the group consumers. One OffsetCommit per message overran the
// single-node group coordinator at ~100-200 commits/s (Phase 9): commit round-trips grew to 15s, heartbeats
// queued behind them and the member was dropped (seat-writer), and committed lag stayed ~30x behind
// what the projectors had really processed, so every crash re-read the backlog. Here the latest offset per
// topic-partition is flushed COMMIT_INTERVAL_MS after the first pending one, and synchronously on
// revoke/stop. A crash redelivers up to one interval of already-handled messages: at-least-once as before,
// which every handler here tolerates (idempotent projections, idempotency-keyed commands).

import type { Message, TopicPartitionOffsetAndMetadata } from '@confluentinc/kafka-javascript';

const COMMIT_INTERVAL_MS = 200;

interface Committable {
  commit(offsets: TopicPartitionOffsetAndMetadata[]): unknown;
  commitSync(offsets: TopicPartitionOffsetAndMetadata[]): unknown;
}

export class OffsetCommitter {
  private readonly pending = new Map<string, TopicPartitionOffsetAndMetadata>();
  private timer: NodeJS.Timeout | undefined;

  constructor(
    private readonly consumer: Committable,
    private readonly label: string,
  ) {}

  /** Call only AFTER the message was fully handled. Per partition handling is serial, so offsets only grow. */
  mark(message: Message): void {
    this.pending.set(`${message.topic}:${message.partition}`, {
      topic: message.topic,
      partition: message.partition,
      offset: message.offset + 1,
    });
    if (!this.timer) {
      this.timer = setTimeout(() => this.flush(false), COMMIT_INTERVAL_MS);
      this.timer.unref();
    }
  }

  flush(sync: boolean): void {
    if (this.timer) clearTimeout(this.timer);
    this.timer = undefined;
    if (this.pending.size === 0) return;
    const offsets = [...this.pending.values()];
    this.pending.clear();
    try {
      if (sync) this.consumer.commitSync(offsets);
      else this.consumer.commit(offsets);
    } catch (err) {
      // Not fatal: an uncommitted offset only means redelivery. Never swallowed silently.
      // eslint-disable-next-line no-console
      console.error(`[${this.label}] offset commit failed, offsets will be redelivered`, err);
    }
  }
}

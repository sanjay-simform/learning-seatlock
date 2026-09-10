// Bounded per-partition dedupe for HoldSeats.idempotency_key. Fixed-count LRU
// (not TTL) -- approved decision, see the Phase 2 design spec. This is the
// "keeps a bounded LRU of recent keys" from .claude/rules/event-sourcing.md;
// the real idempotency guarantee is the aggregate's deterministic decide() plus
// downstream event-version dedupe -- this cache only avoids *redundant* replay,
// see writer.service.ts's ordering note.

export class IdempotencyCache {
  private readonly order: string[] = []; // oldest first
  private readonly seen = new Set<string>();

  constructor(private readonly capacity: number) {}

  has(key: string): boolean {
    return this.seen.has(key);
  }

  record(key: string): void {
    if (this.seen.has(key)) return;
    this.seen.add(key);
    this.order.push(key);
    if (this.order.length > this.capacity) {
      const oldest = this.order.shift();
      if (oldest !== undefined) this.seen.delete(oldest);
    }
  }

  serialize(): readonly string[] {
    return [...this.order];
  }

  restore(keys: readonly string[]): void {
    for (const key of keys) this.record(key);
  }
}

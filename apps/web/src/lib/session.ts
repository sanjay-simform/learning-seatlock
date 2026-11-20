// Anonymous per-browser id for telemetry + bot scoring. Charset matches the gateway's SAFE_ID
// (must start alphanumeric) so GET /sessions/:id/bot-score never 400s for our own ids.
const KEY = 'seatlock.session';

export function sessionId(): string {
  try {
    const existing = localStorage.getItem(KEY);
    if (existing) return existing;
    const id = `s${crypto.randomUUID().replace(/-/g, '').slice(0, 20)}`;
    localStorage.setItem(KEY, id);
    return id;
  } catch {
    return `s${Math.random().toString(36).slice(2, 14)}`; // storage blocked: per-page-load id
  }
}

export interface StoredHold {
  readonly holdId: string;
  readonly performanceId: string;
  readonly seatIds: readonly string[];
  readonly heldAtMs: number;
}
const HOLD_KEY = 'seatlock.hold';

export function saveHold(h: StoredHold): void {
  try { sessionStorage.setItem(HOLD_KEY, JSON.stringify(h)); } catch { /* storage blocked: hold works until refresh */ }
}
export function loadHold(performanceId: string): StoredHold | undefined {
  try {
    const raw = sessionStorage.getItem(HOLD_KEY);
    const h = raw ? (JSON.parse(raw) as StoredHold) : undefined;
    return h && h.performanceId === performanceId ? h : undefined;
  } catch { return undefined; }
}
export function clearHold(): void {
  try { sessionStorage.removeItem(HOLD_KEY); } catch { /* nothing to clear */ }
}

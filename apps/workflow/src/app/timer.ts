// Margin past expiresAt so a slightly-early broker timer or small clock skew does not make the
// writer answer NOT_YET_EXPIRED. ponytail: no re-arm on rejection; add if cross-host skew appears.
export const TIMER_MARGIN_MS = 1_000;

export function timerDelayMs(expiresAtMs: number, nowMs: number): number {
  return Math.max(0, expiresAtMs - nowMs) + TIMER_MARGIN_MS;
}

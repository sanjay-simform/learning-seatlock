import { describe, expect, it } from 'vitest';
import { TIMER_MARGIN_MS, timerDelayMs } from './timer.js';

describe('timerDelayMs', () => {
  it('adds the margin to the remaining time', () => {
    expect(timerDelayMs(10_000, 4_000)).toBe(6_000 + TIMER_MARGIN_MS);
  });
  it('never goes negative for an already-expired hold', () => {
    expect(timerDelayMs(1_000, 9_000)).toBe(TIMER_MARGIN_MS);
  });
});

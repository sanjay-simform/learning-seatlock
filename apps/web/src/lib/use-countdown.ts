'use client';
import { useEffect, useState } from 'react';

const remaining = (untilMs: number | undefined): number =>
  untilMs === undefined ? 0 : Math.max(0, Math.ceil((untilMs - Date.now()) / 1000));

/** Seconds remaining until `untilMs`; 0 when past or undefined. Derived during render (the interval only
 *  forces a re-render), so a freshly set `untilMs` is never read as 0 for one frame -- that frame used to
 *  trip the "hold expired" branch right after a successful hold. */
export function useCountdown(untilMs: number | undefined): number {
  const [, tick] = useState(0);
  useEffect(() => {
    if (untilMs === undefined) return;
    const t = setInterval(() => tick((n) => n + 1), 500);
    return () => clearInterval(t);
  }, [untilMs]);
  return remaining(untilMs);
}

export const mmss = (s: number): string => `${Math.floor(s / 60)}:${String(s % 60).padStart(2, '0')}`;

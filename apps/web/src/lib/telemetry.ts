'use client';
// Fire-and-forget firehose events -> /telemetry/events (Next rewrite -> Go ingest). Batched, never blocks UI.
import { sessionId } from '@/lib/session';

export type TelemetryKind = 'PAGE_VIEW' | 'VIEW_SEATMAP' | 'HOLD_ATTEMPT' | 'QUEUE_JOIN';

interface Ev { sessionId: string; performanceId: string; kind: TelemetryKind; tsMs: number; userAgent: string }

const buf: Ev[] = [];
let timer: ReturnType<typeof setTimeout> | undefined;

async function flush(): Promise<void> {
  timer = undefined;
  const events = buf.splice(0, 500);
  if (events.length === 0) return;
  try {
    const res = await fetch('/telemetry/events', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ events }),
      keepalive: true,
    });
    if (!res.ok) console.warn('telemetry rejected', res.status);
  } catch (err) {
    console.warn('telemetry unavailable', err); // telemetry is best-effort; the UI must not depend on it
  }
}

export function track(kind: TelemetryKind, performanceId = 'home'): void {
  buf.push({ sessionId: sessionId(), performanceId, kind, tsMs: Date.now(), userAgent: navigator.userAgent.slice(0, 200) });
  timer ??= setTimeout(() => void flush(), 1000);
}

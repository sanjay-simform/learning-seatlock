'use client';

import { useEffect, useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import { fetchPerformances } from '@/lib/api';
import { track } from '@/lib/telemetry';
import { EventCard } from '@/components/event-card';

// e2e/smoke runs leave hundreds of throwaway performances in Redis (events.v1 never expires); hide them by default.
const isFixture = (id: string) => /^(local|smoke|perf)-/.test(id);

export default function Home() {
  const [showFixtures, setShowFixtures] = useState(false);
  const q = useQuery({ queryKey: ['performances'], queryFn: fetchPerformances, refetchInterval: 5000 });
  useEffect(() => track('PAGE_VIEW', 'home'), []);
  const list = q.data?.filter((p) => showFixtures || !isFixture(p.performanceId));
  const hidden = (q.data?.length ?? 0) - (list?.length ?? 0);

  return (
    <main className="mx-auto max-w-6xl px-5 pb-20">
      <section className="py-14 sm:py-20">
        <p className="mb-3 inline-block rounded-full bg-primary-soft px-3 py-1 text-xs font-semibold tracking-wide text-accent-foreground">
          LIVE SEATS · NO DOUBLE BOOKINGS
        </p>
        <h1 className="max-w-2xl text-4xl font-semibold leading-[1.1] sm:text-6xl">
          Pick your seat. <span className="text-primary">Watch it lock</span> in real time.
        </h1>
        <p className="mt-5 max-w-xl text-lg text-muted-foreground">
          Every seat is held, paid for and confirmed by an event-driven pipeline. Open the same show in two tabs and
          see seats change hands live.
        </p>
      </section>

      <div className="mb-5 flex items-end justify-between">
        <h2 className="text-2xl font-semibold">Now booking</h2>
        <span className="text-sm text-muted-foreground">updates every few seconds</span>
      </div>

      {q.isLoading && (
        <div className="grid gap-6 sm:grid-cols-2 lg:grid-cols-3">
          {[0, 1, 2].map((i) => <div key={i} className="h-80 animate-pulse rounded-xl bg-muted" />)}
        </div>
      )}
      {q.isError && (
        <div role="alert" className="rounded-xl border border-destructive/30 bg-destructive/5 p-5 text-sm">
          Couldn&apos;t reach the booking API. Is <code>api-gateway</code> running on :3000?
        </div>
      )}
      {list && list.length === 0 && (
        <div className="rounded-xl border border-dashed p-10 text-center text-muted-foreground">
          No performances yet. Seed one:{' '}
          <code className="rounded bg-muted px-1.5 py-0.5">pnpm exec tsx tools/scripts/src/seed-performance.ts demo 8 10</code>
        </div>
      )}
      {list && list.length > 0 && (
        <div className="grid gap-6 sm:grid-cols-2 lg:grid-cols-3">
          {list.map((p) => <EventCard key={p.performanceId} p={p} />)}
        </div>
      )}
      {(hidden > 0 || showFixtures) && (
        <button type="button" onClick={() => setShowFixtures((v) => !v)} className="mt-8 text-xs text-muted-foreground underline underline-offset-4 hover:text-foreground">
          {showFixtures ? 'Hide test fixtures' : `Show ${hidden} test fixtures from e2e runs`}
        </button>
      )}
    </main>
  );
}

'use client';

import { useEffect, useState } from 'react';
import { useMutation, useQuery } from '@tanstack/react-query';
import { Bot, Ban, Radio } from 'lucide-react';
import { ApiError, cancelPerformance, fetchBotScore, fetchPerformances } from '@/lib/api';
import { eventMeta } from '@/lib/catalog';
import { sessionId } from '@/lib/session';
import { track } from '@/lib/telemetry';
import { Button } from '@/components/ui/button';

// NOTE: unauthenticated by design until admin auth lands (same as the underlying API routes).

function BotScoreCard() {
  const [sid, setSid] = useState('');
  useEffect(() => setSid(sessionId()), []);
  const m = useMutation({ mutationFn: (id: string) => fetchBotScore(id) });
  const notFound = m.error instanceof ApiError && m.error.status === 404;

  return (
    <section className="rounded-2xl border bg-card p-6">
      <h2 className="flex items-center gap-2 text-xl font-semibold"><Bot className="size-5" /> Bot score</h2>
      <p className="mt-1 text-sm text-muted-foreground">
        The browser streams page/seat/hold events to the Go telemetry service. Scores appear after a 10s window closes (about 15-30s of activity).
      </p>
      <form className="mt-4 flex gap-2" onSubmit={(e) => { e.preventDefault(); if (sid) m.mutate(sid.trim()); }}>
        <input value={sid} onChange={(e) => setSid(e.target.value)} aria-label="Session id" spellCheck={false}
          className="h-10 min-w-0 flex-1 rounded-full border bg-background px-4 font-mono text-sm" placeholder="session id" />
        <Button type="submit" disabled={m.isPending || !sid}>Look up</Button>
      </form>
      <p className="mt-1.5 text-xs text-muted-foreground">Prefilled with this browser&apos;s session.</p>
      {m.data && (
        <div className="mt-4 rounded-xl bg-muted p-4" role="status">
          <p className="font-display text-4xl font-semibold" style={{ color: m.data.score >= 70 ? 'var(--destructive)' : m.data.score >= 40 ? 'var(--warn)' : 'var(--ok)' }}>{m.data.score}<span className="text-base text-muted-foreground"> / 100</span></p>
          <p className="mt-2 flex flex-wrap gap-1.5">
            {m.data.reasons.length === 0 ? <span className="text-sm text-muted-foreground">No rules fired. Looks human.</span>
              : m.data.reasons.map((r) => <span key={r} className="rounded-full bg-background px-2.5 py-1 text-xs font-medium">{r}</span>)}
          </p>
        </div>
      )}
      {notFound && <p role="status" className="mt-4 text-sm text-muted-foreground">No score yet. Browse a show, then try again in ~30s.</p>}
      {m.isError && !notFound && <p role="alert" className="mt-4 text-sm text-destructive">{m.error instanceof ApiError && m.error.status === 503 ? 'Telemetry service is unavailable.' : m.error.message}</p>}
    </section>
  );
}

function CancelCard() {
  const perfs = useQuery({ queryKey: ['performances'], queryFn: fetchPerformances, refetchInterval: 5000 });
  const m = useMutation({ mutationFn: cancelPerformance });
  const [armed, setArmed] = useState<string | undefined>();

  return (
    <section className="rounded-2xl border bg-card p-6">
      <h2 className="flex items-center gap-2 text-xl font-semibold"><Ban className="size-5" /> Cancel a performance</h2>
      <p className="mt-1 text-sm text-muted-foreground">Marks every seat cancelled and mass-refunds paid orders through the saga. Irreversible.</p>
      <ul className="mt-4 divide-y text-sm">
        {perfs.data?.map((p) => {
          const done = p.total > 0 && p.cancelled === p.total;
          return (
            <li key={p.performanceId} className="flex items-center justify-between gap-3 py-3">
              <span>
                <span className="font-medium">{eventMeta(p.performanceId).title}</span>
                <span className="block font-mono text-xs text-muted-foreground">{p.performanceId} · {p.sold} sold · {p.held} held</span>
              </span>
              {done ? <span className="text-xs font-medium text-destructive">Cancelled</span>
                : armed === p.performanceId ? (
                  <span className="flex gap-1.5">
                    <Button size="sm" variant="destructive" disabled={m.isPending} onClick={() => { m.mutate(p.performanceId); setArmed(undefined); }}>Confirm cancel</Button>
                    <Button size="sm" variant="ghost" onClick={() => setArmed(undefined)}>Keep</Button>
                  </span>
                ) : <Button size="sm" variant="outline" onClick={() => setArmed(p.performanceId)}>Cancel…</Button>}
            </li>
          );
        })}
        {perfs.data?.length === 0 && <li className="py-3 text-muted-foreground">No performances.</li>}
      </ul>
      {m.isSuccess && <p role="status" className="mt-3 text-sm text-ok">Cancellation sent. Seats flip to cancelled within a second or two.</p>}
      {m.isError && <p role="alert" className="mt-3 text-sm text-destructive">{m.error.message}</p>}
    </section>
  );
}

export default function OpsPage() {
  useEffect(() => track('PAGE_VIEW', 'ops'), []);
  return (
    <main className="mx-auto max-w-3xl space-y-6 px-5 py-12">
      <div>
        <p className="mb-2 inline-flex items-center gap-1.5 rounded-full bg-secondary px-3 py-1 text-xs font-semibold text-secondary-foreground"><Radio className="size-3.5" /> OPERATIONS</p>
        <h1 className="text-4xl font-semibold">Ops console</h1>
        <p className="mt-2 text-muted-foreground">Admin tools for the pipeline. No auth yet: do not expose this publicly.</p>
      </div>
      <BotScoreCard />
      <CancelCard />
    </main>
  );
}

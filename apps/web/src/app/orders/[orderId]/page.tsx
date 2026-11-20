'use client';

import { useEffect, useRef } from 'react';
import Link from 'next/link';
import { useParams } from 'next/navigation';
import { useQuery } from '@tanstack/react-query';
import { AlertTriangle, Check, CircleDashed, Loader2, X } from 'lucide-react';
import { ApiError, fetchOrder } from '@/lib/api';
import { eventMeta } from '@/lib/catalog';
import { describeOrder, type StepState } from '@/lib/order-view';
import { Button } from '@/components/ui/button';
import { cn } from '@/lib/utils';

const TONE = {
  progress: 'bg-secondary text-secondary-foreground',
  success: 'bg-ok-soft text-ok',
  warning: 'bg-warn-soft text-warn',
  failure: 'bg-destructive/10 text-destructive',
} as const;

function StepIcon({ state }: { state: StepState }) {
  if (state === 'done') return <Check className="size-4" />;
  if (state === 'failed') return <X className="size-4" />;
  if (state === 'active') return <Loader2 className="size-4 animate-spin" />;
  return <CircleDashed className="size-4" />;
}

export default function OrderPage() {
  const { orderId } = useParams<{ orderId: string }>();
  const started = useRef(Date.now());
  const q = useQuery({
    queryKey: ['order', orderId],
    queryFn: () => fetchOrder(orderId),
    retry: (n, e) => e instanceof ApiError && e.status === 404 && n < 15, // projection lags the POST briefly
    retryDelay: 1000,
    refetchInterval: (query) => {
      const s = query.state.data?.status;
      return s && describeOrder(s).final ? false : 1500;
    },
  });
  useEffect(() => { started.current = Date.now(); }, [orderId]);

  const view = q.data ? describeOrder(q.data.status) : undefined;
  const meta = q.data ? eventMeta(q.data.performanceId) : undefined;

  return (
    <main className="mx-auto max-w-xl px-5 py-12">
      <p className="text-xs font-semibold uppercase tracking-wider text-muted-foreground">Order</p>
      <p className="font-mono text-xs text-muted-foreground">{orderId}</p>

      {!view && !q.isError && (
        <div className="mt-8 flex items-center gap-3 text-muted-foreground" role="status"><Loader2 className="size-5 animate-spin" /> Looking up your order…</div>
      )}
      {q.isError && (
        <div role="alert" className="mt-8 rounded-xl border border-destructive/30 bg-destructive/5 p-5 text-sm">
          {q.error instanceof ApiError && q.error.status === 404 ? 'We could not find this order.' : 'Could not load the order. Is the API running?'}
        </div>
      )}

      {view && meta && q.data && (
        <>
          <h1 className="mt-4 text-4xl font-semibold">{view.headline}</h1>
          <p className="mt-2 text-muted-foreground">{meta.title} · {meta.venue}</p>
          <p className={cn('mt-5 flex items-start gap-3 rounded-xl p-4 text-sm', TONE[view.tone])} role="status">
            {view.tone === 'failure' || view.tone === 'warning' ? <AlertTriangle className="mt-0.5 size-4 shrink-0" /> : null}
            {view.detail}
          </p>

          <ol className="mt-8 space-y-0">
            {view.steps.map((s, i) => (
              <li key={s.label} className="flex gap-4">
                <div className="flex flex-col items-center">
                  <span className={cn('grid size-8 place-items-center rounded-full border',
                    s.state === 'done' && 'border-ok bg-ok-soft text-ok',
                    s.state === 'active' && 'border-primary bg-primary-soft text-primary',
                    s.state === 'failed' && 'border-destructive bg-destructive/10 text-destructive',
                    s.state === 'todo' && 'text-muted-foreground')}>
                    <StepIcon state={s.state} />
                  </span>
                  {i < view.steps.length - 1 && <span className="h-8 w-px bg-border" />}
                </div>
                <p className={cn('pt-1 text-sm', s.state === 'todo' ? 'text-muted-foreground' : 'font-medium')}>{s.label}</p>
              </li>
            ))}
          </ol>

          <div className="mt-8 flex gap-3">
            <Button asChild variant="outline"><Link href={`/performances/${q.data.performanceId}`}>Back to the show</Link></Button>
            <Button asChild variant="ghost"><Link href="/">All events</Link></Button>
          </div>
        </>
      )}
    </main>
  );
}

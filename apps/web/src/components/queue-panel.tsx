'use client';

import { Hourglass, ShieldCheck } from 'lucide-react';
import { Button } from '@/components/ui/button';
import { mmss, useCountdown } from '@/lib/use-countdown';
import type { useQueue } from '@/lib/use-queue';

type Q = ReturnType<typeof useQueue>;

/** Waiting room. Shown when the gateway answers 401 to a hold (gate enabled) or the user opts in. */
export function QueuePanel({ q, required }: { q: Q; required: boolean }) {
  const { ticket, ticketId } = q;
  const left = useCountdown(ticket?.status === 'ADMITTED' ? ticket.admittedUntilMs : undefined);

  if (!ticketId) {
    return (
      <div className={`rounded-xl border p-4 ${required ? 'border-primary/40 bg-primary-soft/60' : 'bg-card'}`}>
        <p className="flex items-center gap-2 text-sm font-semibold"><Hourglass className="size-4" /> Waiting room</p>
        <p className="mt-1 text-sm text-muted-foreground">
          {required
            ? 'This show is busy. Join the line to get an admission pass, then pick your seats.'
            : 'High demand? Join the line for a fair, first-come admission slot.'}
        </p>
        <Button size="sm" className="mt-3" variant={required ? 'default' : 'outline'} onClick={() => void q.join()}>
          Join the queue
        </Button>
        {q.error && <p role="alert" className="mt-2 text-sm text-destructive">{q.error}</p>}
      </div>
    );
  }

  const status = ticket?.status;
  return (
    <div className="rounded-xl border bg-card p-4" aria-live="polite">
      <p className="flex items-center gap-2 text-sm font-semibold"><Hourglass className="size-4" /> Waiting room</p>
      {!ticket && <p className="mt-2 text-sm text-muted-foreground">Getting your place in line…</p>}
      {status === 'WAITING' && (
        <>
          <p className="mt-2 font-display text-4xl font-semibold text-primary">#{ticket?.position ?? '…'}</p>
          <p className="text-sm text-muted-foreground">in line. This updates live; you can keep this tab open.</p>
        </>
      )}
      {status === 'ADMITTED' && (
        <p className="mt-2 flex items-center gap-2 rounded-lg bg-ok-soft px-3 py-2 text-sm font-medium text-ok">
          <ShieldCheck className="size-4" /> You&apos;re in! Pick seats within {mmss(left)}
        </p>
      )}
      {(status === 'EXPIRED' || status === 'LEFT') && (
        <p className="mt-2 text-sm text-warn">{status === 'EXPIRED' ? 'Your admission window ended.' : 'You left the queue.'}</p>
      )}
      <div className="mt-3 flex gap-2">
        {(status === 'EXPIRED' || status === 'LEFT') && <Button size="sm" onClick={() => void q.join()}>Rejoin</Button>}
        {(status === 'WAITING' || status === 'ADMITTED') && (
          <Button size="sm" variant="ghost" onClick={() => void q.leave()}>
            {status === 'ADMITTED' ? 'Release my slot' : 'Leave queue'}
          </Button>
        )}
      </div>
      {q.error && <p role="alert" className="mt-2 text-sm text-destructive">{q.error}</p>}
    </div>
  );
}

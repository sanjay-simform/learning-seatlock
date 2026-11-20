import Link from 'next/link';
import { CalendarDays, MapPin } from 'lucide-react';
import type { PerformanceSummary } from '@/lib/api';
import { eventMeta, formatMoney, TIERS } from '@/lib/catalog';
import { Poster } from '@/components/poster';

export function EventCard({ p }: { p: PerformanceSummary }) {
  const meta = eventMeta(p.performanceId);
  const cancelled = p.total > 0 && p.cancelled === p.total;
  const soldOut = !cancelled && p.available === 0;
  const pct = p.total ? Math.round(((p.total - p.available) / p.total) * 100) : 0;
  const lowest = Math.min(...Object.values(TIERS).map((t) => t.priceCents));

  return (
    <Link
      href={`/performances/${p.performanceId}`}
      className="group flex flex-col overflow-hidden rounded-xl border bg-card transition hover:-translate-y-0.5 hover:shadow-[0_12px_30px_-14px_oklch(0.4_0.1_18/0.35)]"
    >
      <Poster meta={meta} className="h-44" />
      <div className="flex flex-1 flex-col gap-3 p-5">
        <div>
          <h3 className="text-lg font-semibold leading-snug group-hover:text-primary">{meta.title}</h3>
          <p className="mt-1 flex items-center gap-1.5 text-sm text-muted-foreground">
            <MapPin className="size-3.5" /> {meta.venue}, {meta.city}
          </p>
          <p className="mt-0.5 flex items-center gap-1.5 text-sm text-muted-foreground">
            <CalendarDays className="size-3.5" /> {meta.when}
          </p>
        </div>
        <div className="mt-auto">
          <div className="mb-1.5 flex items-center justify-between text-xs">
            <span className={cancelled ? 'font-medium text-destructive' : soldOut ? 'font-medium text-warn' : 'text-ok font-medium'}>
              {cancelled ? 'Cancelled' : soldOut ? 'Sold out' : `${p.available} seats left`}
            </span>
            <span className="text-muted-foreground">{pct}% booked</span>
          </div>
          <div className="h-1.5 overflow-hidden rounded-full bg-muted" role="progressbar" aria-valuenow={pct} aria-valuemin={0} aria-valuemax={100}>
            <div className="h-full rounded-full bg-primary/70 transition-all" style={{ width: `${pct}%` }} />
          </div>
          <p className="mt-3 text-sm">
            from <span className="font-semibold">{formatMoney(lowest)}</span>
          </p>
        </div>
      </div>
    </Link>
  );
}

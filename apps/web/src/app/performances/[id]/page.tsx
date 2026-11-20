'use client';

import { useCallback, useEffect, useMemo, useState } from 'react';
import Link from 'next/link';
import { useParams } from 'next/navigation';
import { useQuery } from '@tanstack/react-query';
import { ArrowLeft, CalendarDays, Clock, MapPin } from 'lucide-react';
import { ApiError, fetchSeatMap, holdSeats } from '@/lib/api';
import { eventMeta, formatMoney, tierOf, totalCents } from '@/lib/catalog';
import { HOLD_TTL_SECONDS } from '@/lib/config';
import { clearHold, loadHold, saveHold, type StoredHold } from '@/lib/session';
import { track } from '@/lib/telemetry';
import { mmss, useCountdown } from '@/lib/use-countdown';
import { useQueue } from '@/lib/use-queue';
import { useSeatMapSocket } from '@/lib/use-seatmap-socket';
import { useSeatMapStore } from '@/store/seatmap-store';
import { Button } from '@/components/ui/button';
import { CheckoutPanel } from '@/components/checkout-panel';
import { Poster } from '@/components/poster';
import { QueuePanel } from '@/components/queue-panel';
import { SeatLegend, SeatMap } from '@/components/seat-map';

const MAX_SEATS = 6;

export default function PerformancePage() {
  const { id: performanceId } = useParams<{ id: string }>();
  const meta = eventMeta(performanceId);
  const { connected } = useSeatMapSocket(performanceId);
  const seats = useSeatMapStore((s) => s.seats);
  const setSnapshot = useSeatMapStore((s) => s.setSnapshot);
  const queue = useQueue(performanceId);

  const [selected, setSelected] = useState<Set<string>>(new Set());
  const [hold, setHold] = useState<StoredHold | undefined>();
  const [holding, setHolding] = useState(false);
  const [notice, setNotice] = useState<string | undefined>();
  const [needQueue, setNeedQueue] = useState(false);

  const query = useQuery({ queryKey: ['seatmap', performanceId], queryFn: () => fetchSeatMap(performanceId) });
  useEffect(() => { if (query.data) setSnapshot(query.data.seats); }, [query.data, setSnapshot]);
  useEffect(() => { track('VIEW_SEATMAP', performanceId); setHold(loadHold(performanceId)); }, [performanceId]);

  const seatList = useMemo(() => Object.values(seats), [seats]);
  const chosen = useMemo(() => seatList.filter((s) => selected.has(s.seatId)), [seatList, selected]);
  const mine = useMemo(() => new Set(hold?.seatIds ?? []), [hold]);
  const heldSeats = useMemo(() => seatList.filter((s) => mine.has(s.seatId)), [seatList, mine]);

  // A seat someone else took while selected drops out of the selection.
  useEffect(() => {
    setSelected((prev) => {
      const next = new Set([...prev].filter((id) => seats[id]?.status === 'AVAILABLE'));
      return next.size === prev.size ? prev : next;
    });
  }, [seats]);

  const holdUntil = hold ? hold.heldAtMs + HOLD_TTL_SECONDS * 1000 : undefined;
  const left = useCountdown(holdUntil);
  const holdConfirmed = hold !== undefined && heldSeats.length === hold.seatIds.length && heldSeats.every((s) => s.status === 'HELD');

  const releaseHold = useCallback((msg?: string) => { clearHold(); setHold(undefined); if (msg) setNotice(msg); }, []);

  // Countdown reached zero: the workflow's expiry timer frees the seats server-side; we just reset the UI.
  useEffect(() => { if (hold && holdUntil !== undefined && left === 0) releaseHold('Your hold expired and the seats were released.'); }, [hold, holdUntil, left, releaseHold]);

  // The hold POST is 202 (outcome arrives async). If the seats never turn HELD, someone else won the race.
  useEffect(() => {
    if (!hold || holdConfirmed) return;
    const t = setTimeout(() => releaseHold('Those seats were taken by someone else a moment earlier. Pick again.'), 8000);
    return () => clearTimeout(t);
  }, [hold, holdConfirmed, releaseHold]);

  function toggle(seatId: string) {
    setNotice(undefined);
    setSelected((prev) => {
      const next = new Set(prev);
      if (next.has(seatId)) next.delete(seatId);
      else if (next.size < MAX_SEATS) next.add(seatId);
      else setNotice(`You can book up to ${MAX_SEATS} seats at once.`);
      return next;
    });
  }

  async function doHold() {
    setHolding(true);
    setNotice(undefined);
    const seatIds = [...selected];
    track('HOLD_ATTEMPT', performanceId);
    try {
      const { holdId } = await holdSeats(performanceId, seatIds, queue.ticket?.status === 'ADMITTED' ? queue.ticket.admissionToken : undefined);
      const h = { holdId, performanceId, seatIds, heldAtMs: Date.now() };
      saveHold(h);
      setHold(h);
      setSelected(new Set());
    } catch (e) {
      if (e instanceof ApiError && e.status === 401) {
        setNeedQueue(true);
        setNotice('This show needs a waiting-room pass. Join the queue first.');
      } else setNotice(e instanceof Error ? `Hold failed: ${e.message}` : 'Hold failed.');
    } finally {
      setHolding(false);
    }
  }

  const total = totalCents(hold ? heldSeats : chosen);
  const cancelled = seatList.length > 0 && seatList.every((s) => s.status === 'CANCELLED');
  const showQueue = needQueue || queue.ticketId !== undefined;

  return (
    <main className="mx-auto max-w-6xl px-5 pb-20">
      <Link href="/" className="mt-6 inline-flex items-center gap-1.5 text-sm text-muted-foreground hover:text-foreground">
        <ArrowLeft className="size-4" /> All events
      </Link>

      <section className="mt-4 overflow-hidden rounded-2xl border bg-card sm:flex">
        <Poster meta={meta} className="h-32 sm:h-auto sm:w-56" />
        <div className="flex-1 p-6">
          <h1 className="text-3xl font-semibold">{meta.title}</h1>
          <div className="mt-2 flex flex-wrap gap-x-5 gap-y-1 text-sm text-muted-foreground">
            <span className="flex items-center gap-1.5"><MapPin className="size-4" />{meta.venue}, {meta.city}</span>
            <span className="flex items-center gap-1.5"><CalendarDays className="size-4" />{meta.when}</span>
          </div>
          <p className="mt-3 inline-flex items-center gap-2 rounded-full bg-muted px-3 py-1 text-xs">
            <span className={`size-2 rounded-full ${connected ? 'bg-ok' : 'animate-pulse bg-warn'}`} />
            {connected ? 'Live: seats update instantly' : 'Connecting…'}
          </p>
        </div>
      </section>

      <div className="mt-8 grid gap-8 lg:grid-cols-[1fr_22rem]">
        <section aria-label="Choose seats" className="rounded-2xl border bg-card p-5 sm:p-8">
          {query.isLoading && <div className="h-72 animate-pulse rounded-xl bg-muted" />}
          {query.isError && <p role="alert" className="text-sm text-destructive">Could not load the seat map. Is this performance seeded?</p>}
          {cancelled && <p role="status" className="mb-4 rounded-lg bg-destructive/10 p-3 text-sm text-destructive">This performance was cancelled. Paid orders are being refunded.</p>}
          {seatList.length > 0 && (
            <>
              <SeatMap seats={seatList} selected={selected} mine={mine} disabled={holding || !!hold} onToggle={toggle} />
              <div className="mt-8 border-t pt-4"><SeatLegend /></div>
            </>
          )}
        </section>

        <aside className="space-y-4 lg:sticky lg:top-24 lg:self-start">
          {showQueue && <QueuePanel q={queue} required={needQueue} />}

          <div className="rounded-2xl border bg-card p-5">
            <h2 className="text-lg font-semibold">Your booking</h2>
            {notice && <p role="status" className="mt-3 rounded-lg bg-warn-soft px-3 py-2 text-sm text-warn">{notice}</p>}

            {!hold && chosen.length === 0 && <p className="mt-3 text-sm text-muted-foreground">Select up to {MAX_SEATS} seats on the map.</p>}

            {(hold ? heldSeats : chosen).length > 0 && (
              <ul className="mt-3 divide-y text-sm">
                {(hold ? heldSeats : chosen).map((s) => (
                  <li key={s.seatId} className="flex items-center justify-between py-2">
                    <span><span className="font-medium">{s.seatId}</span> <span className="text-muted-foreground">· {tierOf(s.priceTierId).label}</span></span>
                    <span>{formatMoney(tierOf(s.priceTierId).priceCents)}</span>
                  </li>
                ))}
                <li className="flex items-center justify-between pt-3 text-base font-semibold"><span>Total</span><span>{formatMoney(total)}</span></li>
              </ul>
            )}

            {!hold && (
              <Button size="lg" className="mt-4 w-full" disabled={chosen.length === 0 || holding || cancelled} onClick={() => void doHold()}>
                {holding ? 'Reserving…' : chosen.length ? `Reserve ${chosen.length} seat${chosen.length > 1 ? 's' : ''}` : 'Reserve seats'}
              </Button>
            )}

            {hold && !holdConfirmed && <p className="mt-4 text-sm text-muted-foreground" aria-live="polite">Securing your seats…</p>}
            {hold && holdConfirmed && (
              <div className="mt-4 space-y-4">
                <p className="flex items-center justify-between rounded-lg bg-primary-soft px-3 py-2 text-sm font-medium text-accent-foreground">
                  <span className="flex items-center gap-2"><Clock className="size-4" /> Seats held for</span>
                  <span className="font-display text-lg tabular-nums" aria-live="off">{mmss(left)}</span>
                </p>
                <CheckoutPanel performanceId={performanceId} holdId={hold.holdId} amountCents={total} />
                <Button variant="ghost" size="sm" className="w-full text-muted-foreground" onClick={() => releaseHold('Hold dropped. Your seats will free up when the hold times out.')}>
                  Choose different seats
                </Button>
              </div>
            )}
          </div>

          {!showQueue && (
            <button type="button" className="w-full text-center text-xs text-muted-foreground underline underline-offset-4 hover:text-foreground" onClick={() => setNeedQueue(true)}>
              Busy? Use the waiting room
            </button>
          )}
        </aside>
      </div>
    </main>
  );
}

'use client';

import { useRef } from 'react';
import { cn } from '@/lib/utils';
import { tierOf, TIERS } from '@/lib/catalog';
import type { Seat } from '@/lib/api';

interface Props {
  seats: readonly Seat[];
  selected: ReadonlySet<string>;
  mine: ReadonlySet<string>; // seats held by this browser's active hold
  disabled?: boolean;
  onToggle: (seatId: string) => void;
}

function parse(seatId: string): { row: string; col: number } {
  const [row, col] = seatId.split('-');
  return { row: row ?? '?', col: Number(col ?? 0) };
}

const STATUS_LABEL: Record<Seat['status'], string> = { AVAILABLE: 'available', HELD: 'held by someone', SOLD: 'sold', CANCELLED: 'cancelled' };

export function SeatMap({ seats, selected, mine, disabled, onToggle }: Props) {
  // Seats that just changed status get a one-shot flash so live updates are noticeable.
  const prev = useRef(new Map<string, string>());
  const flash = new Set<string>();
  for (const s of seats) if (prev.current.has(s.seatId) && prev.current.get(s.seatId) !== s.status) flash.add(s.seatId);
  prev.current = new Map(seats.map((s) => [s.seatId, s.status]));

  const rows = new Map<string, Seat[]>();
  for (const s of seats) {
    const { row } = parse(s.seatId);
    rows.set(row, [...(rows.get(row) ?? []), s]);
  }
  const sorted = [...rows.entries()].sort(([a], [b]) => a.localeCompare(b));

  return (
    <div className="overflow-x-auto pb-2">
      <div className="mx-auto w-fit min-w-full px-2">
        <div aria-hidden className="mx-auto mb-8 w-4/5 max-w-xl">
          <div
            className="h-7 rounded-t-[100%] border-t-4 border-primary/40"
            style={{ background: 'linear-gradient(to bottom, var(--primary-soft), transparent)' }}
          />
          <p className="-mt-1 text-center text-[11px] font-semibold uppercase tracking-[0.3em] text-muted-foreground">Stage</p>
        </div>

        <div role="group" aria-label="Seat map" className="flex flex-col items-center gap-2">
          {sorted.map(([row, rowSeats], i) => {
            const tier = tierOf(rowSeats[0]?.priceTierId ?? '');
            const prevTier = i > 0 ? tierOf(sorted[i - 1]?.[1][0]?.priceTierId ?? '') : undefined;
            return (
              <div key={row} className="flex flex-col items-center gap-2">
                {tier !== prevTier && (
                  <p className="mt-3 text-xs font-semibold uppercase tracking-wider text-muted-foreground first:mt-0">
                    {tier.label}
                  </p>
                )}
                <div className="flex items-center gap-2">
                  <span className="w-5 text-right text-xs font-medium text-muted-foreground">{row}</span>
                  <div className="flex gap-1.5">
                    {rowSeats.slice().sort((a, b) => parse(a.seatId).col - parse(b.seatId).col).map((s) => {
                      const t = tierOf(s.priceTierId);
                      const isMine = mine.has(s.seatId);
                      const isSel = selected.has(s.seatId);
                      const free = s.status === 'AVAILABLE';
                      const locked = !free && !isMine;
                      return (
                        <button
                          key={s.seatId}
                          type="button"
                          disabled={locked || disabled}
                          aria-pressed={isSel}
                          aria-label={`Seat ${s.seatId}, ${t.label}, ${isMine ? 'held by you' : STATUS_LABEL[s.status]}`}
                          title={`${s.seatId} · ${t.label}`}
                          onClick={() => onToggle(s.seatId)}
                          style={
                            free && !isSel
                              ? { backgroundColor: `var(${t.cssVar})`, borderColor: `var(${t.edgeVar})` }
                              : undefined
                          }
                          className={cn(
                            'grid size-8 place-items-center rounded-t-lg rounded-b-sm border text-[11px] font-medium transition-all sm:size-9',
                            free && !isSel && 'hover:-translate-y-0.5 hover:shadow-sm',
                            isSel && 'border-primary bg-primary text-primary-foreground shadow-sm',
                            isMine && 'border-primary bg-primary-soft text-accent-foreground ring-2 ring-primary/60',
                            s.status === 'HELD' && !isMine && 'seat-hatch border-transparent bg-[var(--seat-held)] text-[var(--seat-held-ink)]',
                            (s.status === 'SOLD' || s.status === 'CANCELLED') &&
                              'border-transparent bg-[var(--seat-sold)] text-[var(--seat-sold-ink)]',
                            s.status === 'CANCELLED' && 'line-through',
                            locked && 'cursor-not-allowed',
                            flash.has(s.seatId) && 'seat-flash',
                          )}
                        >
                          {parse(s.seatId).col}
                        </button>
                      );
                    })}
                  </div>
                  <span className="w-5 text-xs font-medium text-muted-foreground">{row}</span>
                </div>
              </div>
            );
          })}
        </div>
      </div>
    </div>
  );
}

export function SeatLegend() {
  const swatch = 'inline-block size-4 rounded-t-md rounded-b-sm border';
  return (
    <ul className="flex flex-wrap items-center gap-x-5 gap-y-2 text-xs text-muted-foreground">
      {Object.values(TIERS).map((t) => (
        <li key={t.label} className="flex items-center gap-1.5">
          <span className={swatch} style={{ backgroundColor: `var(${t.cssVar})`, borderColor: `var(${t.edgeVar})` }} />
          {t.label}
        </li>
      ))}
      <li className="flex items-center gap-1.5"><span className={cn(swatch, 'border-primary bg-primary')} /> Selected</li>
      <li className="flex items-center gap-1.5"><span className={cn(swatch, 'border-primary bg-primary-soft ring-2 ring-primary/60')} /> Yours (held)</li>
      <li className="flex items-center gap-1.5"><span className={cn(swatch, 'seat-hatch border-transparent bg-[var(--seat-held)]')} /> Held by someone</li>
      <li className="flex items-center gap-1.5"><span className={cn(swatch, 'border-transparent bg-[var(--seat-sold)]')} /> Sold</li>
    </ul>
  );
}

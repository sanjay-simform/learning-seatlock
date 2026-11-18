'use client';

import { cn } from '@/lib/utils';
import type { Seat } from '@/lib/api';

interface SeatMapGridProps {
  seats: readonly Seat[];
  selected: ReadonlySet<string>;
  onToggle: (seatId: string) => void;
}

function parseSeatId(seatId: string): { row: string; col: number } {
  const [row, col] = seatId.split('-');
  return { row: row ?? '?', col: Number(col ?? 0) };
}

export function SeatMapGrid({ seats, selected, onToggle }: SeatMapGridProps) {
  const rows = new Map<string, Seat[]>();
  for (const seat of seats) {
    const { row } = parseSeatId(seat.seatId);
    const bucket = rows.get(row) ?? [];
    bucket.push(seat);
    rows.set(row, bucket);
  }
  const sortedRows = [...rows.entries()].sort(([a], [b]) => a.localeCompare(b));

  return (
    <div className="flex flex-col gap-2">
      {sortedRows.map(([row, rowSeats]) => (
        <div key={row} className="flex items-center gap-2">
          <span className="w-6 text-sm text-muted-foreground">{row}</span>
          <div className="flex gap-2">
            {rowSeats
              .slice()
              .sort((a, b) => parseSeatId(a.seatId).col - parseSeatId(b.seatId).col)
              .map((seat) => {
                const isSelected = selected.has(seat.seatId);
                const isHeld = seat.status !== 'AVAILABLE'; // HELD, SOLD, CANCELLED: not selectable
                const isSold = seat.status === 'SOLD';
                const isCancelled = seat.status === 'CANCELLED';
                return (
                  <button
                    key={seat.seatId}
                    type="button"
                    disabled={isHeld}
                    onClick={() => onToggle(seat.seatId)}
                    title={`${seat.seatId} -- ${seat.status}${seat.holdId ? ` (${seat.holdId})` : ''}`}
                    className={cn(
                      'size-9 rounded-md border text-xs font-medium transition-colors',
                      isHeld && 'cursor-not-allowed border-transparent bg-muted text-muted-foreground',
                      isSold && 'bg-destructive/20 text-destructive',
                      isCancelled && 'line-through opacity-50',
                      !isHeld && isSelected && 'border-primary bg-primary text-primary-foreground',
                      !isHeld && !isSelected && 'border-input bg-background hover:bg-accent',
                    )}
                  >
                    {parseSeatId(seat.seatId).col}
                  </button>
                );
              })}
          </div>
        </div>
      ))}
    </div>
  );
}

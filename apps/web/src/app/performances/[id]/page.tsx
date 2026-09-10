'use client';

import { useEffect, useMemo, useState } from 'react';
import { useParams } from 'next/navigation';
import { useMutation, useQuery } from '@tanstack/react-query';
import { fetchSeatMap, holdSeats } from '@/lib/api';
import { useSeatMapSocket } from '@/lib/use-seatmap-socket';
import { useSeatMapStore } from '@/store/seatmap-store';
import { SeatMapGrid } from '@/components/seat-map-grid';
import { Button } from '@/components/ui/button';

export default function PerformancePage() {
  const params = useParams<{ id: string }>();
  const performanceId = params.id;

  const { connected } = useSeatMapSocket(performanceId);
  const seats = useSeatMapStore((s) => s.seats);
  const setSnapshot = useSeatMapStore((s) => s.setSnapshot);
  const [selected, setSelected] = useState<Set<string>>(new Set());

  // TanStack Query owns the initial REST fetch (the read model may already
  // have state before the socket's own snapshot arrives); the socket then
  // takes over as the live source of truth via the store.
  const query = useQuery({
    queryKey: ['seatmap', performanceId],
    queryFn: () => fetchSeatMap(performanceId),
  });

  useEffect(() => {
    if (query.data) setSnapshot(query.data.seats);
  }, [query.data, setSnapshot]);

  const holdMutation = useMutation({
    mutationFn: (seatIds: string[]) => holdSeats(performanceId, seatIds, `web-${Date.now()}`),
    onSuccess: () => setSelected(new Set()),
  });

  const seatList = useMemo(() => Object.values(seats), [seats]);

  function toggle(seatId: string) {
    setSelected((prev) => {
      const next = new Set(prev);
      if (next.has(seatId)) next.delete(seatId);
      else next.add(seatId);
      return next;
    });
  }

  return (
    <main className="mx-auto flex max-w-2xl flex-col gap-6 px-4 py-10">
      <header className="flex items-center justify-between">
        <div>
          <h1 className="text-xl font-semibold">{performanceId}</h1>
          <p className="text-sm text-muted-foreground">
            {connected ? 'live' : 'connecting...'} -- {seatList.length} seats
          </p>
        </div>
      </header>

      {query.isLoading && <p className="text-sm text-muted-foreground">Loading seat map...</p>}
      {query.isError && <p className="text-sm text-destructive">Could not load seat map.</p>}

      {seatList.length > 0 && <SeatMapGrid seats={seatList} selected={selected} onToggle={toggle} />}

      <div className="flex items-center gap-3">
        <Button
          disabled={selected.size === 0 || holdMutation.isPending}
          onClick={() => holdMutation.mutate([...selected])}
        >
          {holdMutation.isPending ? 'Holding...' : `Hold ${selected.size || ''} seat${selected.size === 1 ? '' : 's'}`}
        </Button>
        {holdMutation.isError && <span className="text-sm text-destructive">Hold failed.</span>}
      </div>
    </main>
  );
}

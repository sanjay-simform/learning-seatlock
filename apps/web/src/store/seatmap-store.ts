// Live seat state, driven by the websocket. TanStack Query owns the initial
// fetch (see the performance page); this store owns what changes after that
// -- the snapshot on subscribe, and every delta after. See
// .claude/rules/architecture.md: realtime-gateway pushes, the client merges.
import { create } from 'zustand';
import type { Seat } from '@/lib/api';

export type SeatDelta = Pick<Seat, 'seatId' | 'status' | 'holdId'> &
  Partial<Pick<Seat, 'section' | 'priceTierId'>>;

interface SeatMapStore {
  seats: Record<string, Seat>;
  setSnapshot: (seats: readonly Seat[]) => void;
  applyDelta: (deltas: readonly SeatDelta[]) => void;
}

export const useSeatMapStore = create<SeatMapStore>((set) => ({
  seats: {},

  setSnapshot: (seats) =>
    set(() => ({
      seats: Object.fromEntries(seats.map((s) => [s.seatId, s])),
    })),

  applyDelta: (deltas) =>
    set((state) => {
      const next = { ...state.seats };
      for (const delta of deltas) {
        const existing = next[delta.seatId];
        next[delta.seatId] = {
          seatId: delta.seatId,
          status: delta.status,
          holdId: delta.holdId,
          section: delta.section ?? existing?.section ?? '',
          priceTierId: delta.priceTierId ?? existing?.priceTierId ?? '',
        };
      }
      return { seats: next };
    }),
}));

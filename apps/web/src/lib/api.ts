// Deliberately a local DTO, not an import from @seatlock/seat-map-codec --
// the web app must not pull backend-only packages (ioredis, pg, the Kafka
// client) into its bundle. See .claude/rules/conventions.md.
import { API_URL } from '@/lib/config';

export interface Seat {
  readonly seatId: string;
  readonly section: string;
  readonly priceTierId: string;
  readonly status: 'AVAILABLE' | 'HELD' | 'SOLD' | 'CANCELLED';
  // No holdId: the server never exposes it (it is the checkout capability). The page only
  // knows the holdId its own POST /holds returned (HoldResult).
}

export interface SeatMapResponse {
  readonly performanceId: string;
  readonly seats: readonly Seat[];
}

export async function fetchSeatMap(performanceId: string): Promise<SeatMapResponse> {
  const res = await fetch(`${API_URL}/performances/${performanceId}/seatmap`);
  if (!res.ok) throw new Error(`fetchSeatMap failed: ${res.status}`);
  return res.json();
}

export interface HoldResult {
  readonly accepted: boolean;
  readonly correlationId: string;
  readonly holdId: string;
}

export async function holdSeats(performanceId: string, seatIds: string[]): Promise<HoldResult> {
  const res = await fetch(`${API_URL}/performances/${performanceId}/holds`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ seatIds }),
  });
  if (!res.ok) throw new Error(`holdSeats failed: ${res.status}`);
  return res.json();
}

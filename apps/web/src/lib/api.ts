// Deliberately local DTOs, not imports from backend libs -- the web bundle must not pull ioredis/pg/Kafka.
import { API_URL } from '@/lib/config';

export type SeatStatus = 'AVAILABLE' | 'HELD' | 'SOLD' | 'CANCELLED';

export interface Seat {
  readonly seatId: string;
  readonly section: string;
  readonly priceTierId: string;
  readonly status: SeatStatus;
  // No holdId: the server never exposes it (it is the checkout capability).
}

export interface PerformanceSummary {
  readonly performanceId: string;
  readonly total: number;
  readonly available: number;
  readonly held: number;
  readonly sold: number;
  readonly cancelled: number;
}

export type OrderStatus =
  | 'PENDING_PAYMENT' | 'PAID' | 'CONFIRMED' | 'PAYMENT_FAILED'
  | 'REFUNDING' | 'REFUNDED' | 'REFUND_STUCK' | 'FAILED';

export interface Order {
  readonly orderId: string;
  readonly status: OrderStatus;
  readonly performanceId: string;
  readonly updatedAtMs: number;
}

export type TicketStatus = 'WAITING' | 'ADMITTED' | 'LEFT' | 'EXPIRED';
export interface Ticket {
  readonly ticketId: string;
  readonly status: TicketStatus;
  readonly position?: number;
  readonly admittedUntilMs?: number;
  readonly admissionToken?: string;
}

export interface BotScore {
  readonly sessionId: string;
  readonly score: number;
  readonly reasons: readonly string[];
  readonly windowStartMs: number;
}

export class ApiError extends Error {
  constructor(readonly status: number, message: string) {
    super(message);
  }
}

async function call<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`${API_URL}${path}`, {
    ...init,
    headers: { 'Content-Type': 'application/json', ...init?.headers },
  });
  if (!res.ok) {
    let msg = `${res.status}`;
    try {
      const body = (await res.json()) as { message?: string | string[] };
      msg = [body.message].flat().filter(Boolean).join(', ') || msg;
    } catch {
      /* non-JSON error body: keep the status */
    }
    throw new ApiError(res.status, msg);
  }
  return res.json() as Promise<T>;
}

const post = <T>(path: string, body?: unknown, headers?: Record<string, string>) =>
  call<T>(path, { method: 'POST', body: body === undefined ? undefined : JSON.stringify(body), headers });

export const fetchPerformances = () =>
  call<{ performances: PerformanceSummary[] }>('/performances').then((r) => r.performances);

export const fetchSeatMap = (id: string) => call<{ performanceId: string; seats: Seat[] }>(`/performances/${id}/seatmap`);

export const holdSeats = (id: string, seatIds: string[], admissionToken?: string) =>
  post<{ holdId: string; correlationId: string }>(
    `/performances/${id}/holds`,
    { seatIds },
    admissionToken ? { 'X-Admission-Token': admissionToken } : undefined,
  );

export const createOrder = (id: string, body: { holdId: string; paymentToken: string; amountCents: number }) =>
  post<{ orderId: string }>(`/performances/${id}/orders`, body);

export const fetchOrder = (orderId: string) => call<Order>(`/orders/${orderId}`);

export const joinQueue = (id: string) => post<{ ticketId: string }>(`/performances/${id}/queue`);
export const fetchTicket = (id: string, ticketId: string) => call<Ticket>(`/performances/${id}/queue/${ticketId}`);
export const leaveQueue = (id: string, ticketId: string) =>
  call<{ accepted: boolean }>(`/performances/${id}/queue/${ticketId}`, { method: 'DELETE' });

export const cancelPerformance = (id: string) => post<{ accepted: boolean }>(`/performances/${id}/cancel`);
export const fetchBotScore = (sessionId: string) => call<BotScore>(`/sessions/${sessionId}/bot-score`);

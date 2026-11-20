'use client';
import { useCallback, useEffect, useRef, useState } from 'react';
import { io } from 'socket.io-client';
import { WS_URL } from '@/lib/config';
import { fetchTicket, joinQueue, leaveQueue, type Ticket } from '@/lib/api';
import { track } from '@/lib/telemetry';

const KEY = (perf: string) => `seatlock.ticket.${perf}`;

/** Waiting-room ticket: join via REST, then live pushes (queue.admitted/expired) with a 2s poll as the
 *  source of truth for position + admission token (the token is minted by the gateway on GET). */
export function useQueue(performanceId: string) {
  const [ticketId, setTicketId] = useState<string | undefined>();
  const [ticket, setTicket] = useState<Ticket | undefined>();
  const [error, setError] = useState<string | undefined>();
  const idRef = useRef<string | undefined>(undefined);

  useEffect(() => {
    try {
      const saved = sessionStorage.getItem(KEY(performanceId));
      if (saved) setTicketId(saved);
    } catch { /* storage blocked */ }
  }, [performanceId]);

  const refresh = useCallback(async () => {
    const id = idRef.current;
    if (!id) return;
    try {
      setTicket(await fetchTicket(performanceId, id));
      setError(undefined);
    } catch (e) {
      // 404 right after join = projection not caught up yet; keep polling
      setError(e instanceof Error && e.message !== 'ticket not found' ? e.message : undefined);
    }
  }, [performanceId]);

  useEffect(() => {
    idRef.current = ticketId;
    if (!ticketId) return;
    void refresh();
    const poll = setInterval(() => void refresh(), 2000);
    const socket = io(WS_URL, { transports: ['websocket'] });
    socket.on('connect', () => {
      socket.emit('queue:subscribe', { performanceId });
      socket.emit('ticket:subscribe', { ticketId });
    });
    for (const ev of ['queue.progress', 'queue.admitted', 'queue.expired']) socket.on(ev, () => void refresh());
    return () => {
      clearInterval(poll);
      socket.disconnect();
    };
  }, [ticketId, performanceId, refresh]);

  const join = useCallback(async () => {
    setError(undefined);
    try {
      const { ticketId: id } = await joinQueue(performanceId);
      track('QUEUE_JOIN', performanceId);
      try { sessionStorage.setItem(KEY(performanceId), id); } catch { /* storage blocked */ }
      setTicket(undefined);
      setTicketId(id);
    } catch (e) {
      setError(e instanceof Error ? e.message : 'could not join');
    }
  }, [performanceId]);

  const leave = useCallback(async () => {
    const id = idRef.current;
    if (!id) return;
    try { await leaveQueue(performanceId, id); } catch (e) { setError(e instanceof Error ? e.message : 'could not leave'); return; }
    try { sessionStorage.removeItem(KEY(performanceId)); } catch { /* storage blocked */ }
    setTicketId(undefined);
    setTicket(undefined);
  }, [performanceId]);

  return { ticketId, ticket, error, join, leave };
}

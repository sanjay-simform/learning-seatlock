'use client';

import { useEffect, useState } from 'react';
import { io } from 'socket.io-client';
import { WS_URL } from '@/lib/config';
import { useSeatMapStore } from '@/store/seatmap-store';
import type { SeatDelta } from '@/store/seatmap-store';
import type { Seat } from '@/lib/api';

/** Subscribes to a performance's room and feeds snapshot/delta messages into
 *  the seat-map store. Reconnect resubscribes and gets a fresh full
 *  snapshot -- see realtime-gateway's SeatMapGateway. */
export function useSeatMapSocket(performanceId: string): { connected: boolean } {
  const [connected, setConnected] = useState(false);
  const setSnapshot = useSeatMapStore((s) => s.setSnapshot);
  const applyDelta = useSeatMapStore((s) => s.applyDelta);

  useEffect(() => {
    const socket = io(WS_URL, { transports: ['websocket'] });

    const subscribe = () => {
      socket.emit('subscribe:performance', { performanceId });
    };

    socket.on('connect', () => {
      setConnected(true);
      subscribe(); // also runs on reconnect -- gets a fresh full snapshot
    });
    socket.on('disconnect', () => setConnected(false));
    socket.on('seatmap:snapshot', (msg: { seats: Seat[] }) => setSnapshot(msg.seats));
    socket.on('seatmap:delta', (msg: { seats: SeatDelta[] }) => applyDelta(msg.seats));

    return () => {
      socket.disconnect();
    };
  }, [performanceId, setSnapshot, applyDelta]);

  return { connected };
}

// Load-generator child process: holds N Socket.io clients, counts deliveries and samples latency.
// Controlled by the parent over IPC. Separate processes so one JS event loop is not the bottleneck.
import { io, Socket } from 'socket.io-client';

const clients: Socket[] = [];
let deliveries = 0;
let lat: number[] = [];
let sampleEvery = 1;
let seen = 0;

process.on('message', async (m: { cmd: string; [k: string]: unknown }) => {
  if (m.cmd === 'connect') {
    const urls = m.urls as string[];
    const n = m.n as number;
    sampleEvery = m.sampleEvery as number;
    let failed = 0;
    for (let i = 0; i < n; i += 50) {
      await Promise.all(
        Array.from({ length: Math.min(50, n - i) }, (_, j) =>
          new Promise<void>((res) => {
            const s = io(urls[(i + j) % urls.length] as string, { transports: ['websocket'], reconnection: false });
            s.on('chat', (c: { text: string }) => {
              deliveries++;
              if (++seen % sampleEvery === 0) lat.push(Date.now() - Number(c.text));
            });
            s.on('connect', () => (clients.push(s), res()));
            s.on('connect_error', () => (failed++, res()));
          }),
        ),
      );
    }
    process.send?.({ ev: 'connected', ok: clients.length, failed });
  } else if (m.cmd === 'send') {
    // emit `rate` msgs/s for `ms` using this process's first client; text = send timestamp
    const rate = m.rate as number;
    const ms = m.ms as number;
    const per = Math.max(1, Math.round(rate / 100));
    let sent = 0;
    const t = setInterval(() => {
      for (let i = 0; i < per; i++) clients[0]?.emit('chat', String(Date.now()));
      sent += per;
    }, (per / rate) * 1000);
    setTimeout(() => (clearInterval(t), process.send?.({ ev: 'sent', sent })), ms);
  } else if (m.cmd === 'report') {
    process.send?.({ ev: 'report', deliveries, lat });
    deliveries = 0;
    seen = 0;
    lat = [];
  } else if (m.cmd === 'exit') {
    clients.forEach((c) => c.close());
    process.exit(0);
  }
});

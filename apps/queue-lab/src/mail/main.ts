import { createMailServer } from './server';
import { startFakeSmtp } from './smtp';
import { startMailWorker } from './worker';

// usage: tsx src/mail/main.ts smtp|server|worker   (env: SMTP_PORT 1025, SMTP_LIMIT/SMTP_WINDOW_MS provider cap (default none), SMTP_HOST, PORT 4101, WORKER_ID, CONCURRENCY)
const role = process.argv[2];
const smtpPort = Number(process.env['SMTP_PORT'] ?? 1025);

async function main(): Promise<() => Promise<void>> {
  if (role === 'smtp') {
    const limit = Number(process.env['SMTP_LIMIT'] ?? Infinity);
    const windowMs = Number(process.env['SMTP_WINDOW_MS'] ?? 60_000);
    const s = await startFakeSmtp(smtpPort, { limit, windowMs });
    console.log(`[smtp] fake SMTP on 127.0.0.1:${s.port}, provider cap ${limit} per ${windowMs / 1000}s`);
    const t = setInterval(() => console.log('[smtp]', JSON.stringify(s.stats)), 10_000);
    return async () => {
      clearInterval(t);
      await s.close();
    };
  }
  if (role === 'server') {
    const s = await createMailServer({ port: Number(process.env['PORT'] ?? 4101) });
    console.log(`[mail-server] http://localhost:${s.port}`);
    return s.close;
  }
  if (role === 'worker') {
    const id = process.env['WORKER_ID'] ?? `mail-worker-${process.pid}`;
    const w = startMailWorker(id, {
      smtpHost: process.env['SMTP_HOST'],
      smtpPort,
      concurrency: Number(process.env['CONCURRENCY'] ?? 2),
    });
    console.log(`[${id}] mail worker up (smtp ${process.env['SMTP_HOST'] ?? '127.0.0.1'}:${smtpPort})`);
    return w.close;
  }
  throw new Error('usage: main.ts smtp|server|worker');
}

main().then((close) => {
  const stop = () => void close().then(() => process.exit(0));
  process.on('SIGINT', stop);
  process.on('SIGTERM', stop);
});

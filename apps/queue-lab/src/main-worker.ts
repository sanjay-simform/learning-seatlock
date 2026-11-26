import { startWorker } from './worker';

const id = process.env['WORKER_ID'] ?? `worker-${process.pid}`;
const w = startWorker(id, Number(process.env['CONCURRENCY'] ?? 5));
console.log(`[${id}] worker up`);
const stop = () => void w.close().then(() => process.exit(0));
process.on('SIGINT', stop);
process.on('SIGTERM', stop);

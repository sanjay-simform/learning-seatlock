import { createServer } from './server';

const port = Number(process.env['PORT'] ?? 4001);
const id = process.env['INSTANCE_ID'] ?? `server-${port}`;

createServer({ port, id }).then((s) => {
  console.log(`[${id}] http://localhost:${s.port}`);
  const stop = () => void s.close().then(() => process.exit(0));
  process.on('SIGINT', stop);
  process.on('SIGTERM', stop);
});

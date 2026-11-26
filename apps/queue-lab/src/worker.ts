import { Job, Worker } from 'bullmq';
import { beat, HEARTBEAT_MS, JobData, JobResult, newRedis, PREFIX, publish, QUEUE } from './shared';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export function startWorker(id: string, concurrency = 5) {
  const conn = newRedis();
  const hb = newRedis();
  let processed = 0;
  let active = 0;

  const worker = new Worker<JobData, JobResult>(
    QUEUE,
    async (job: Job<JobData, JobResult>) => {
      active++;
      const t0 = Date.now();
      try {
        const steps = 4;
        for (let i = 1; i <= steps; i++) {
          await sleep((job.data.durationMs * (0.5 + Math.random())) / steps);
          await job.updateProgress({ worker: id, attempt: job.attemptsMade + 1, pct: (i / steps) * 100 });
        }
        if (Math.random() < job.data.failRate) throw new Error(`simulated failure on ${id}`);
        return { worker: id, ms: Date.now() - t0 };
      } finally {
        active--;
        processed++;
      }
    },
    { connection: conn, prefix: PREFIX, concurrency },
  );
  // an unhandled 'error' event would crash the process; BullMQ re-connects itself
  worker.on('error', (e) => console.error(`[${id}] worker error`, e.message));

  // the worker is the single producer of the lifecycle log (servers only consume), so nothing is duplicated
  const log = (type: string, f: Record<string, string | number>) =>
    void publish(hb, type, { worker: id, ...f }).catch((e: Error) => console.error(`[${id}] xadd failed`, e.message));
  worker.on('completed', (job) => log('completed', { jobId: job.id ?? '', attempt: job.attemptsMade }));
  worker.on('failed', (job, err) =>
    log(job && job.attemptsMade >= (job.opts.attempts ?? 1) ? 'failed' : 'retry', {
      jobId: job?.id ?? '',
      attempt: job?.attemptsMade ?? 0,
      reason: err.message,
    }),
  );

  const timer = setInterval(
    () => void beat(hb, { kind: 'worker', id, ts: Date.now(), processed, active }).catch(() => undefined),
    HEARTBEAT_MS,
  );

  return {
    async close(): Promise<void> {
      clearInterval(timer);
      await worker.close(); // waits for in-flight jobs: graceful, no stalled jobs
      conn.disconnect();
      hb.disconnect();
    },
  };
}

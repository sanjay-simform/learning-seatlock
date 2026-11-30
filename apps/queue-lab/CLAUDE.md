# queue-lab

Standalone BullMQ + Socket.io multi-instance playground. **Unrelated to seatlock**: imports none of its libs, own tags
(`scope:lab`), own Redis key prefix (`lab:*`, shared dev Redis on :16379). Not part of the roadmap.

- `src/server.ts` — http + Socket.io with `@socket.io/redis-adapter`; REST `POST /api/jobs`, `POST /api/clear`; serves `public/index.html` (the UI, no build step).
- `src/worker.ts` — BullMQ `Worker` (concurrency, progress, simulated failures; 3 attempts, exponential backoff).
- Redis Stream `lab:stream` (workers XADD every outcome; MAXLEN ~10k). Each server is a consumer of group `lab-audit` (XREADGROUP, XACK; XAUTOCLAIM of entries idle >10s) and pushes entries to its clients as `stream`. `GET /api/stream?from=` = XRANGE replay.
- `GET /api/sse` — SSE tail of the same stream; SSE `id:` = stream entry id, so `Last-Event-ID` (or `?from=`) resumes exactly. Polls XRANGE every 500ms per connection.
- `src/shared.ts` — queue name, Redis, heartbeats (hash `lab:instances`, stale after 3.5s).
- Run: `./x`-free: `pnpm nx serve @lab/queue-lab` = 2 servers (:4001/:4002) + 2 workers. Single: `nx run @lab/queue-lab:server|worker` (env `PORT`, `INSTANCE_ID`, `WORKER_ID`, `CONCURRENCY`, `REDIS_URL`).
- Test: `NX_SKIP_NX_CACHE=true pnpm nx test @lab/queue-lab` (needs Redis up; 2 servers + 2 workers in-process).

Bulk mailer (`src/mail/`, UI `public/mail.html` on :4101): campaign of up to 1M recipients -> planner job -> batches of 500 -> any mail worker -> local fake SMTP.
- Run: `pnpm nx run @lab/queue-lab:mail` = fake SMTP :1025 + server :4101 + 2 workers; or `tsx src/mail/main.ts smtp|server|worker` (env `SMTP_HOST`/`SMTP_PORT` point workers at a real catcher such as Mailpit instead).
- Queues `lab-mail-campaign` (planner), `lab-mail-batch` (send, exponential backoff, `attempts`/`backoffMs` per campaign), `lab-mail-dlq` (no worker; `POST /api/mail/dlq/requeue` un-settles and re-enqueues). Campaign counters: hash `lab:mail:c:<id>`.
- Rate limit (`PUT /api/mail/config`, hash `lab:mail:config`): one Redis token bucket shared by all workers (Lua, Redis TIME). Each batch SNAPSHOTS the limit when the planner enqueues it, and the planner keeps <= 2 batches waiting (`LOOKAHEAD`), so a UI change reaches the next batches only, never ones already enqueued.
- Failure model: temp error (4xx/connection) -> only the undelivered recipients are retried by the batch (`updateData` + throw); 5xx -> DLQ `bounced` at once; retries exhausted -> DLQ `dead`. Fake SMTP behaviour by recipient prefix: `bounce-*` 550, `flaky-*` 451 twice then ok, `dead-*` 451 always.
- Provider cap: fake SMTP can enforce a real-provider limit (`SMTP_LIMIT` recipients per `SMTP_WINDOW_MS`, sliding; default none). Above it every RCPT gets `450 4.7.1` = a temporary failure, so a sender that ignores the cap burns retries and ends in the DLQ; set the UI limit <= the provider cap. Demo (cap 100/2min, 4 workers, 1M campaign, UI limit 50/min): 100 sent in 119s, 0 throttled; UI limit 600/min: 469 throttled in 60s. Throttled recipients are retried only after their 500-recipient batch pass ends (use smaller batches under a tight cap). No automatic slow-down on 450s.
- At-least-once: a crash between SMTP accept and the counters re-sends that recipient (marked `ponytail:` in worker.ts).
- Test: `test/mail.spec.ts` (in-process SMTP + server + 2 workers; deletes `lab:mail:*` and its queues afterwards). Smoke (20k recipients, bounce 1%/flaky 2%, 2 workers x concurrency 2, limit 600k/min): done in ~14s = ~1.4k mails/s, counts exact (19800 sent, 200 bounced -> DLQ). One run, loadgen = same machine.

Gotchas
- BullMQ emits a retried attempt as `delayed` (attemptsMade > 0); `failed` is final only.
- Every server relays QueueEvents with `io.local.emit` (io.emit would deliver N times with N servers); the adapter is used only for cross-server chat.
- Clients use websocket-only transport, so no sticky sessions/load balancer are needed (no LB in this project).

Load test: `cd apps/queue-lab && pnpm exec tsx bench/load.ts [queue|stream|socket|all]` (spawns real servers/workers/loadgens, needs Redis, wipes `lab:*` after). Results in this session: 1 worker 2.8k jobs/s, 4 workers 6.3k jobs/s (conc 50, 10ms jobs); stream group drain 9.3k entries/s; Socket.io 400 clients ~370k deliveries/s (p99 675ms) / 2000 clients p99 <1s up to ~200 msg/s (370k deliveries/s). One machine, loadgen shares CPU, one run each.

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

Gotchas
- BullMQ emits a retried attempt as `delayed` (attemptsMade > 0); `failed` is final only.
- Every server relays QueueEvents with `io.local.emit` (io.emit would deliver N times with N servers); the adapter is used only for cross-server chat.
- Clients use websocket-only transport, so no sticky sessions/load balancer are needed (no LB in this project).

Load test: `cd apps/queue-lab && pnpm exec tsx bench/load.ts [queue|stream|socket|all]` (spawns real servers/workers/loadgens, needs Redis, wipes `lab:*` after). Results in this session: 1 worker 2.8k jobs/s, 4 workers 6.3k jobs/s (conc 50, 10ms jobs); stream group drain 9.3k entries/s; Socket.io 400 clients ~370k deliveries/s (p99 675ms) / 2000 clients p99 <1s up to ~200 msg/s (370k deliveries/s). One machine, loadgen shares CPU, one run each.

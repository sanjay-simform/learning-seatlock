# stream-lab: 1k events/s experiment — design

**Summary.** `stream-lab` is a standalone experimental project (own folder at the repo root, like `queue-lab`) that models a fleet GPS tracking pipeline: ~1,000 simulated vehicles emit a **ping** about once a second (~1k events/s sustained), RabbitMQ carries them through an exchange to one quorum queue per consumer (aggregator, anomaly detector, UI feed), and a Vite + TypeScript Canvas UI shows the live map, throughput, queue depth, latency and alerts. Everything is TypeScript on Node 24. Visual prototype: [events-1k-experiment-visual.html](events-1k-experiment-visual.html).

## Terms

- **event**: one small JSON record produced by a source and flowing through the pipeline; 1k/s is the sustained target. Avoid: message, record.
- **ping**: one GPS location event emitted by one vehicle; the unit of the 1k/s stream. Avoid: tick, heartbeat.

## Why

User's words: "create new experimental project to handle 1k events per second and a sensible and realword usecase project and a ui to visulize this as well." RabbitMQ was required explicitly by the user ("i want to use rabbitmq specifically"), so Kafka was dropped from the original recommendation.

## Locked decisions

**Use case (Q1): Fleet GPS tracking.** Chosen: A.

| Option | UX | Correct | Risk | Cost |
|---|---|---|---|---|
| **A. Fleet GPS tracking, live map** | good | good | good | good |
| B. IoT sensor monitoring | mixed | good | good | good |
| C. Payment fraud scoring | mixed | good | mixed | good |
| D. Clickstream analytics | mixed | good | good | good |

Rejected: B, D have a weaker visual payoff than moving dots on a map; C overlaps the repo's saga/telemetry themes. The map uses a plain canvas grid, no hosted map tiles (self-hosted rule).

**Location and isolation (Q2): standalone folder in this repo.** Chosen: A. Own package.json/compose, no imports from seatlock libs, not part of `./x check`.

| Option | UX | Correct | Risk | Cost |
|---|---|---|---|---|
| **A. Standalone folder (like queue-lab)** | good | good | good | good |
| B. New Nx apps reusing libs/messaging | mixed | mixed | mixed | mixed |
| C. Separate git repository | mixed | good | good | good |

Rejected: B drags experiment code into the seatlock invariants and the 9-minute `./x check`; C loses the ability to copy patterns from the repo. Cost accepted: no direct reuse of libs/messaging (patterns are copied by hand).

**Transport (Q3): exchange plus one quorum queue per consumer.** Chosen: A (after the RabbitMQ requirement rewrote the question). Topic/fanout exchange, one quorum queue each for aggregator, anomaly and UI feed, publisher confirms, competing consumers inside each group.

| Option | UX | Correct | Risk | Cost |
|---|---|---|---|---|
| **A. Exchange + per-consumer quorum queues** | good | good | good | mixed |
| B. One RabbitMQ Stream, independent offsets | good | good | mixed | good |
| C. Single classic queue, one worker pool | mixed | mixed | mixed | good |

Rejected: B needs the stream plugin enabled and is less proven here (revisit if replaying history into the UI matters); C couples all work into one pool and hides backpressure per consumer. Weakest axis of A is cost: each message is stored and acked once per consumer (~3k deliveries/s) and there is no replay. Use a dedicated vhost/queue prefix so it never touches seatlock queues on the shared Compose broker.

**UI delivery (Q8): batched SSE snapshots every 250ms.** Chosen: A. The UI-feed consumer coalesces state and pushes one snapshot (changed vehicle positions, zone counts, metrics, alerts) 4 times a second; the canvas interpolates movement.

| Option | UX | Correct | Risk | Cost |
|---|---|---|---|---|
| **A. 250ms batched SSE snapshots** | good | good | good | good |
| B. Every ping over WebSocket | good | mixed | poor | poor |
| C. Browser polls REST each second | mixed | good | good | good |

Rejected: B makes the UI feed the bottleneck; C is too coarse. Cost accepted: positions up to 250ms old; show this "UI-feed lag" as its own metric, separate from pipeline latency.

**Processing (Q5): stateful per vehicle.** Chosen: A. In-memory latest position and speed per vehicle, per-zone grid counts every second, anomaly rule (speeding or stopped too long).

| Option | UX | Correct | Risk | Cost |
|---|---|---|---|---|
| **A. Per-vehicle state + zone counts + anomaly** | good | good | mixed | mixed |
| B. Stateless zone counts only | mixed | good | good | good |
| C. A plus Postgres history | good | mixed | poor | poor |

Rejected: B too trivial to stress consumers; C adds a database bottleneck that muddies the 1k/s result. Weakest axis of A is risk: per-vehicle ordering with competing consumers requires partitioning by vehicle id (e.g. consistent-hash exchange).

## Routine choices

- **UI stack (Q4):** standalone Vite + TS page, Canvas 2D map, small SSE endpoint from the backend (not Next.js, not plain SVG).
- **Language (Q6):** TypeScript on Node 24 everywhere (amqplib, plain Node HTTP for SSE). Go and NestJS rejected; Go is the upgrade path if pushing toward 50k/s.
- **Load shape and success (Q7):** simulator with a live rate control in the UI (1k default, slider to 5k+), bursts, and a slow-consumer toggle. Success = 1k/s sustained for 10 min, end-to-end p99 under 500ms, queue depth flat. A max-rate benchmark can come later.
- **Name (Q9):** `stream-lab`.

## Verified facts

None established by exploration; decisions came from the interview and the repo context in CLAUDE.md (existing Compose RabbitMQ image `seatlock/rabbitmq:4.2.9-delayed`, `queue-lab` precedent, ~6GB RAM budget).

## Risks

- Shared dev RabbitMQ: isolate with a dedicated vhost/prefix.
- Per-vehicle ordering needs partitioning by vehicle id across competing consumers.
- End-to-end latency needs a timestamp on every ping and a histogram in the aggregator.
- Quorum queues store and ack per consumer: ~3k deliveries/s at 3 consumers, no replay.
- A single Node event loop caps headroom well below 50k/s.
- The visual prototype uses fake data and was not run in a browser.

## Deferred

- RabbitMQ Streams (Q3 option B): reopen if replaying history into the UI becomes a goal.
- Max-rate benchmark script (Q7 option C): after the 1k/s criteria pass.
- Persisted trip history in Postgres (Q5 option C).

## Open threads

None.

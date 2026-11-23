# Phase 8 — Gate scanning (design, approved, built)

Status: approved and built. The user approved the draft ("approved, go ahead and build it") on 2026-11-23, but every design call below is still the assistant's default (user said "just draft it with your defaults"), not an individually reviewed user decision — see decisions.md #38.

## Intent
Learning goal (roadmap): edge dedup, partition tolerance, reconciliation. Scanners keep admitting people with no
connection to the server, dedupe locally, and reconcile later. Today a confirmed order ends at "seats SOLD": **no ticket / admission credential exists**
(`ticket.issue` is only a planned queue), so this phase also introduces tickets.

## Goals
- Offline-verifiable ticket credential per sold seat (scanner holds only a public key).
- Simulated scanner devices (no hardware) that survive a partition: verify, dedupe at the edge, queue scans, sync on reconnect.
- Server reconciliation: duplicate entries across gates detected and flagged; result identical regardless of sync arrival order.
- Read model rebuildable from the log (Kafka stays source of truth).

## Non-goals
Web UI for gates, hardware/camera/QR rendering, gate-to-gate gossip, acting on duplicates (alerts/blocks), multi-venue device management,
real PKI / key rotation, ticket transfer, per-device auth beyond one shared sync secret.

## Anti-goals
Gate availability must not depend on the server (a reject-because-offline design is a failure). No new single-writer host, no new infra, no new broker client outside `libs/messaging`.

## Approaches (decision A chosen as default)
- **A (chosen). Availability: accept at every gate, detect duplicates at reconciliation.** Real-world default; fits event sourcing (scan = fact).
- B. Pre-partition the ticket space per gate: no duplicates possible, but a ticket at the wrong gate is refused while offline. Rejected: violates the anti-goal.
- Reconciliation placement: **(chosen) a commutative, idempotent fold run as a projection** (no single writer, no host, rebuildable) vs a stateful `workflow` host (single writer, restore from log). The fold needs no total order, so a host adds machinery for nothing.

## Design
**Ticket.** `ticketId = "${orderId}:${seatId}"`. Credential = `v1.<b64url(performanceId|ticketId)>.<b64url(Ed25519 sig)>`, signed by api-gateway (`TICKET_SIGNING_KEY`, Ed25519 PEM),
verified with the public key (`GET /gates/public-key`). No issuance event: tickets are derived from `OrderConfirmed` (+ new `seatIds`), signed on read (`GET /orders/:orderId/tickets`, only if CONFIRMED).
Refund after confirm (`OrderRefunded`, e.g. PERFORMANCE_CANCELLED) = revocation; offline scanners learn it only from the manifest on their next sync.

**Scan fact** (`seatlock.scans.v1`, key `performanceId`, 6 partitions, infinite retention, explicit `partitionForKey`): `TicketScanned { performanceId, ticketId, gateId, deviceSeq, scannedAtMs, outcome }`
(`outcome` = what the device decided: `ACCEPTED` | `REJECTED_*`; only `ACCEPTED` scans count as entries). Identity = `(gateId, deviceSeq)`; redelivery/re-sync is a no-op.
api-gateway produces it from `POST /gates/:gateId/sync` (device-observed facts, ingest-style like telemetry; added to the boundary table). Envelope ids per project rule; `causationId` = `eventId` (no upstream cause).

**Reconciliation fold** (pure, `libs/domain/src/lib/gate`, `{initial, apply}`; set-not-accumulate, mutation-free): per ticket keep the set of accepted entries keyed by `(gateId, deviceSeq)`.
`first` = min by `(scannedAtMs, gateId, deviceSeq)`; `status` = `ENTERED` (1 entry) | `DUPLICATE_ENTRY` (>1). Commutative + idempotent => any arrival order / redelivery yields the same state (property-tested over permutations).
Known limit: device clock skew can mislabel which scan was "first"; the duplicate flag itself is symmetric and unaffected.
Also reconciled: accepted scan of a ticket later revoked => `SCANNED_AFTER_REVOCATION` (derived at read time from the order read model, not stored).

**Projection.** projector group `seatlock.projector.gate-redis` over `scans.v1` -> Redis `gate:<perf>:ticket:<ticketId>` (hash) + `gate:<perf>:duplicates` (set). The orders projection (`orders-redis`) additionally stores `seatIds` and a per-performance revoked set.

**Scanner device** (`libs/gate-scanner`, pure state machine + simulator CLI): `scan(credential, nowMs)` -> `ACCEPTED` | `REJECTED_INVALID` | `REJECTED_REVOKED` (manifest) | `REJECTED_DUPLICATE_LOCAL` (edge dedup, this device only);
appends every decision to an outbox with monotonically increasing `deviceSeq`; `sync()` posts the outbox and applies the returned manifest `{revoked[], generatedAtMs}`; outbox entries are removed only after a 2xx (at-least-once; server dedups).
Offline-first: `scan` never touches the network.

**Interfaces (api-gateway):** `GET /orders/:orderId/tickets`, `GET /gates/public-key`, `GET /performances/:id/gate-manifest`, `POST /gates/:gateId/sync {performanceId, scans[]}` (<=500 scans, 202, returns manifest).
Gate routes require `X-Gate-Key` == `GATE_SYNC_KEY` (>=32 chars; startup error if unset when `GATES_ENABLED=true`; default `false`, routes 404), `timingSafeEqual`.
Validation at the boundary: ids via `ParseSafeIdPipe`/SAFE_ID, bounded batch, bounded numeric fields, `scannedAtMs` within sane range.

## Constraints
Additive proto only (`OrderConfirmed.seat_ids = 3`, new `gate.proto`; `buf breaking` clean). Old `OrderConfirmed` facts have no seats => no tickets for pre-Phase-8 orders (accepted gap). Deploy projector before api-gateway sync routes; ~6GB RAM budget unchanged (no new service).

## Left to the builder
Exact Redis field names, manifest paging beyond the first cut, simulator CLI flags, base64url helper reuse.

## Open items (not decided; flag for user)
Admin auth for gate routes (one shared key only), key rotation, clock-skew policy beyond documenting it, whether duplicates should ever trigger an action.

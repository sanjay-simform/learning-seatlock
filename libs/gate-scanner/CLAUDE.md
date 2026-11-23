# libs/gate-scanner

Pure offline scanner device state machine (`type:domain`; depends only on `@seatlock/ticket-credential`).
State in, new state out; never mutates input; no I/O, clock or random (`nowMs` is a parameter).

- `createScanner`, `scan(s, credential, performanceId, nowMs) -> [Scanner, ScanOutcome]`, `pendingBatch(s, max)`,
  `acked(s, upToSeq)`, `applyManifest(s, {revoked, generatedAtMs})`.
- Outcome precedence: INVALID (bad signature or other performance) > REVOKED > DUPLICATE_LOCAL > ACCEPTED.
  Dedup is per device only; cross-device duplicates are the gateway's reconciliation job.
- EVERY decision (rejects too) takes `deviceSeq = nextSeq++` and enters the outbox: seqs are gapless.
- REJECTED_INVALID entries have `ticketId: ''` (the credential is untrusted/unparseable). The sync layer must
  not drop them (that would leave a seq gap): send with a placeholder ticketId matching the gateway's SAFE_ID.
- `acked` removes entries with `deviceSeq <= upToSeq`; idempotent, a stale lower ack is a no-op. A lost ack =
  resend the same `pendingBatch`; the gateway dedups by (gateId, deviceSeq).
- Manifest: older `generatedAtMs` ignored; equal = idempotent re-apply. `revoked` holds ticket ids.
- Ids are untrusted: sets/keys are `performanceId|ticketId` strings in `Set`s (no object keys), so `__proto__` is safe.
- Copy-on-write sets are O(n) per accepted scan (fine for a gate's few thousand tickets).
- **Identity contract:** the reconciliation identity is `(gateId, deviceSeq)`. `gateId` must be unique per physical device and `deviceSeq` must never reset (a reinstall/state loss restarting at 1 reuses identities, and the server then treats the new scans as redeliveries: a duplicate entry can be hidden and rejection counts undercount). Nothing enforces this yet; real fix = add a device/boot id to the identity.
- One performance per device session: sync takes one `performanceId` per batch, `acked` is cumulative by seq and `applyManifest` replaces the whole revoked set.

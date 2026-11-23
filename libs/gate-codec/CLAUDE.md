# libs/gate-codec

Adapter (type:infra) between the gate-scan domain fact (`TicketScannedFact`, `@seatlock/domain`) and the
protobuf wire type (`TicketScanned`, `gate.proto`). Mirrors `waiting-room-codec`.

- Topic: `seatlock.scans.v1`, key = performanceId (`keyForTicketScanned`).
  `encodeTicketScanned` / `decodeTicketScanned`.
- Boundaries: no broker clients; envelopes via `@seatlock/messaging` helpers only.

Policy: `undefined` ONLY for an unknown envelope type (forward compat). A KNOWN type with an empty
performanceId/ticketId/gateId, or an UNSPECIFIED/unknown outcome, THROWS `GateCodecError` (proto3 decodes
missing as ""/0; a silently dropped scan would hide a duplicate entry in reconciliation).

`deviceSeq`/`scannedAtMs` cross the wire as int64 and are `Number`s in the domain (ms epoch fits in 2^53).

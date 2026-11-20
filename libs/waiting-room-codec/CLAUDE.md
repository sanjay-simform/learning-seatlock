# libs/waiting-room-codec

Adapter (type:infra) between the waiting-room domain types (`@seatlock/domain`) and the protobuf
wire types (`waiting_room.proto`). Mirrors `checkout-codec`.

- Topics: `seatlock.waiting-room-commands.v1` (inputs, `encodeWaitingRoomCommand`/`decodeWaitingRoomCommand`)
  and `seatlock.waiting-room.v1` (facts, `encodeWaitingRoomEvent`/`decodeWaitingRoomEvent`).
  Kafka key = performanceId (`keyForWaitingRoomCommand`/`keyForWaitingRoomEvent`).
- Boundaries: no broker clients; envelopes via `@seatlock/messaging` helpers only.

Policy: `undefined` ONLY for an unknown envelope type (forward compat). A KNOWN type with an empty
performanceId/ticketId THROWS `WaitingRoomCodecError` (proto3 decodes missing as ""; the host
restores by replaying the facts topic, so a silent drop corrupts the queue).

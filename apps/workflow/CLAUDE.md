# workflow

Hold-lifecycle timers + notifications (stateless) AND the checkout saga host (stateful single writer).

## Flow
- Holds: `seatlock.events.v1`, group `seatlock.workflow.holds` (`EventConsumer`): `SeatsHeld` -> delayed
  `hold.expire` timer + `NotifyEmail HOLD_PLACED`; `HoldExpired` -> `HOLD_EXPIRED`; `NOT_YET_EXPIRED` -> `warn`.
  `q.hold.expire` -> `ExpireHold` on commands.v1. `q.notify.email` -> log line. No re-arm (`TIMER_MARGIN_MS`).
- Saga (`app/saga/`): group `seatlock.workflow.saga` (`PartitionedCommandConsumer`) over `[events.v1, saga-commands.v1]`
  (co-partitioned, key performanceId). Restore = replay `seatlock.saga.v1` partition from 0 (no snapshots), then
  re-emit `pendingEffects`. Per input: `decide` -> append to `saga.v1` (same partition) -> fold -> effects:
  `payment.charge`/`payment.refund` tasks, `payment.timeout` delayed timer (`PAYMENT_TIMEOUT_MS`), `ConfirmReservation`
  on commands.v1. Only `ReservationConfirmed`/`HoldConfirmRejected`/`HoldExpired`/`PerformanceCancelled` are saga inputs.
- Waiting room (`app/waiting-room/`): group `seatlock.workflow.waiting-room` (`PartitionedCommandConsumer`) over
  `seatlock.waiting-room-commands.v1`. Restore = replay `seatlock.waiting-room.v1` partition from 0 (no snapshots).
  Per command: `waitingRoomMachine.decide` -> append to waiting-room.v1 (same partition) -> fold. No decision groups, no
  effects. A timer (`ADMISSION_TICK_MS`) sends `AdmitTick` per active performance to its OWN commands topic (explicit
  partition); one in flight per performance, cleared when handled/failed/revoked. `/health` `waitingRoom`.
- Mock PSP (`app/psp/`) + `q.payment.timeout` report back ONLY via saga-commands.v1 (the partition owner decides).

## Failure policy (saga)
Facts before effects; an effect failing after its append THROWS -> exit uncommitted -> restart re-emits owed effects
(idempotent downstream). One decision = one fact GROUP (headers `x-saga-group-index/total`, causationId = input):
restore folds only complete groups, so a crash mid-append is re-decided cleanly. No producer fencing (no Kafka txns:
Compose broker can't). `SagaCodecError`/undecodable facts are fatal; duplicate inputs no-op via `decide`.
Boundaries: never reads/writes seat state; writes commands.v1, saga.v1, saga-commands.v1, RabbitMQ; brokers only via `@seatlock/messaging`.

## Env
`KAFKA_BROKERS`, `RABBITMQ_URL`, `PORT` (3003), `NOTIFICATION_DRIVER` (only `log`), `PAYMENT_TIMEOUT_MS` (10000, 100..600000), `HOLD_TTL_SECONDS`,
`ADMISSION_TICK_MS` (1000, 50..60000), `ADMISSION_BATCH` (10, 1..1000), `ADMISSION_CAPACITY` (100, 1..100000), `ADMISSION_TTL_MS` (120000, 1000..3600000).
Test-only: `WORK_QUEUE_PREFIX`, `WORKFLOW_EVENTS_TOPIC`, `WORKFLOW_GROUP_PURPOSE`, `WORKFLOW_SAGA_GROUP_PURPOSE`,
`WORKFLOW_SAGA_TOPIC`, `WORKFLOW_SAGA_COMMANDS_TOPIC`, `WORKFLOW_WAITING_ROOM_GROUP_PURPOSE`, `WORKFLOW_WAITING_ROOM_TOPIC`, `WORKFLOW_WAITING_ROOM_COMMANDS_TOPIC` (tests create them, 6 partitions; never use the shared saga topics).

## Gotchas
- Resetting `...holds` re-sends notifications; a fresh saga group re-reads inputs from earliest and re-emits owed effects. `/health` `timersArmed` is process-local. webpack needs the `@confluentinc/kafka-javascript` external.

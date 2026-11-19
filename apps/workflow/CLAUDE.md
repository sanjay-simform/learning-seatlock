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
- Mock PSP (`app/psp/`) + `q.payment.timeout` report back ONLY via saga-commands.v1 (the partition owner decides).

## Failure policy (saga)
Facts before effects. An effect failing after its append THROWS -> consumer exits uncommitted -> restart replays
saga.v1 and re-emits owed effects (all idempotent downstream). `SagaCodecError` and an undecodable saga.v1 fact
are fatal, never skipped. Duplicate inputs are no-ops via `decide` (no extra dedupe layer).

Boundaries: never reads/writes seat state; writes commands.v1, saga.v1, saga-commands.v1, RabbitMQ; brokers only via `@seatlock/messaging`.

## Env
`KAFKA_BROKERS`, `RABBITMQ_URL`, `PORT` (3003), `NOTIFICATION_DRIVER` (only `log`), `PAYMENT_TIMEOUT_MS` (10000, 100..600000), `HOLD_TTL_SECONDS`.
Test-only: `WORK_QUEUE_PREFIX`, `WORKFLOW_EVENTS_TOPIC`, `WORKFLOW_GROUP_PURPOSE`, `WORKFLOW_SAGA_GROUP_PURPOSE`,
`WORKFLOW_SAGA_TOPIC`, `WORKFLOW_SAGA_COMMANDS_TOPIC` (tests create them, 6 partitions; never use the shared saga topics).

## Gotchas
- Resetting group `...holds` re-sends notifications; a fresh saga group re-reads inputs from earliest and re-emits owed effects for every order in its saga topic.
- `/health` `timersArmed` is process-local. webpack needs the `@confluentinc/kafka-javascript` external.

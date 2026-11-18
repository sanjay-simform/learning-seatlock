# workflow

Stateless hold-lifecycle orchestrator. Arms hold-expiry timers, turns fired timers into
`ExpireHold` commands, sends notifications (`log` driver only for now).

## Flow
- Kafka `seatlock.events.v1` (group `seatlock.workflow.holds`, via `EventConsumer`):
  `SeatsHeld` -> `HoldExpiryTimer` (delayed publish, routing key `hold.expire`) + `NotifyEmail HOLD_PLACED`;
  `HoldExpired` -> `NotifyEmail HOLD_EXPIRED`; `HoldExpireRejected NOT_YET_EXPIRED` -> `warn` log
  (stuck-hold signature, nothing published). Everything else ignored.
- RabbitMQ `q.hold.expire` -> `ExpireHold` on `seatlock.commands.v1` (key = performanceId,
  `causationId` = timer eventId). `q.notify.email` -> log line. `WorkQueue` runs both handlers in
  the envelope's correlation context; failures retry, then dead-letter with `x-last-error` (`./x dlq`).

## Boundaries
Never reads seat state, never writes events. Broker access only via `@seatlock/messaging`.
Timer delay = `max(0, expiresAt - now) + 1s` margin (`TIMER_MARGIN_MS`); no re-arm on a NOT_YET_EXPIRED reject (logged as `warn` only).

## Env
`KAFKA_BROKERS`, `RABBITMQ_URL`, `PORT` (3003), `NOTIFICATION_DRIVER` (only `log`; anything else aborts startup).
Test-only: `WORK_QUEUE_PREFIX`, `WORKFLOW_EVENTS_TOPIC`, `WORKFLOW_GROUP_PURPOSE`.

## Gotchas
- Resetting/replaying group `seatlock.workflow.holds` RE-SENDS notifications and re-arms timers
  (at-least-once; a duplicate ExpireHold is rejected HOLD_NOT_FOUND, harmless; emails are not). Never reset casually.
- `timersArmed` on `/health` is a process-local counter, not queue depth.
- webpack needs the `@confluentinc/kafka-javascript` external (see `webpack.config.js`).

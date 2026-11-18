import { NotifyEmailSchema, type Envelope } from '@seatlock/contracts';
import { createLogger } from '@seatlock/logging';
import { unpackPayload } from '@seatlock/messaging';

const log = createLogger({ service: 'workflow' });

/** Fails fast on anything but the `log` driver (smtp/fcm arrive with their own phase). */
export function assertNotificationDriver(): void {
  const driver = process.env['NOTIFICATION_DRIVER'] ?? 'log';
  if (driver !== 'log') throw new Error(`NOTIFICATION_DRIVER "${driver}" is not implemented; only "log" is`);
}

export async function sendNotification(envelope: Envelope): Promise<void> {
  const n = unpackPayload(envelope, NotifyEmailSchema);
  log.info(
    { driver: 'log', kind: n.kind, performanceId: n.performanceId, holdId: n.holdId, seatIds: n.seatIds },
    'notification sent',
  );
}

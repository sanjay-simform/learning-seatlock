#!/usr/bin/env -S pnpm exec tsx
// Publishes a SeedPerformance command. This is the ONLY way a performance's seat
// catalog comes to exist -- see .claude/rules/event-sourcing.md#seat-catalog-is-
// event-sourced-too. Usage: tsx seed-performance.ts <performanceId> [rows] [cols]
// With no rows/cols, SEAT_PROFILE (theatre 2k | arena 20k | stadium 50k seats) picks the grid.

import { newId } from '@seatlock/logging';
import { COMMANDS_TOPIC, DEV_PARTITION_COUNT, KafkaProducer, partitionForKey } from '@seatlock/messaging';
import { encodeCommand, keyForCommand } from '@seatlock/seat-map-codec';
import type { Command, SeatDef } from '@seatlock/domain';

const [performanceId, rowsArg, colsArg] = process.argv.slice(2);
if (!performanceId) {
  console.error('usage: seed-performance.ts <performanceId> [rows=5] [cols=6]');
  process.exit(2);
}

const PROFILES: Record<string, [number, number]> = { theatre: [40, 50], arena: [100, 200], stadium: [250, 200] };
const profile = process.env['SEAT_PROFILE'];
if (profile && !PROFILES[profile]) {
  console.error(`SEAT_PROFILE must be one of ${Object.keys(PROFILES).join('|')}, got "${profile}"`);
  process.exit(2);
}
const [profileRows, profileCols] = (profile && PROFILES[profile]) || [5, 6];
const rows = Number(rowsArg ?? profileRows);
const cols = Number(colsArg ?? profileCols);
const brokers = process.env['KAFKA_BROKERS'] ?? 'localhost:19092';

const labelFor = (r: number): string => (r >= 26 ? labelFor(Math.floor(r / 26) - 1) : '') + String.fromCharCode(65 + (r % 26));
const seats: SeatDef[] = [];
for (let r = 0; r < rows; r++) {
  const rowLabel = labelFor(r); // A..Z, AA.. (profiles exceed 26 rows)
  for (let c = 1; c <= cols; c++) {
    // Front quarter premium, back quarter balcony (only when there are enough rows to tell them apart).
    const band = Math.ceil(rows / 4);
    const [section, priceTierId] =
      rows < 4 ? ['orchestra', 'tier-standard']
      : r < band ? ['premium', 'tier-premium']
      : r >= rows - band ? ['balcony', 'tier-balcony']
      : ['orchestra', 'tier-standard'];
    seats.push({ seatId: `${rowLabel}-${c}`, section, priceTierId });
  }
}

const command: Command = {
  type: 'SeedPerformance',
  performanceId,
  seats,
  requestedAtMs: Date.now(),
};

const correlationId = newId();
const packed = encodeCommand(command, { correlationId, causationId: correlationId });

const key = keyForCommand(command);
const partition = partitionForKey(key, DEV_PARTITION_COUNT);

const producer = new KafkaProducer({ 'bootstrap.servers': brokers });
await producer.connect();
await producer.send(COMMANDS_TOPIC, key, packed, partition);
await producer.disconnect();

console.log(
  `seeded ${performanceId}: ${seats.length} seats (${rows} rows x ${cols} cols), ` +
    `partition=${partition}, correlationId=${correlationId}`,
);

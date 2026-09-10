import { DataSource } from 'typeorm';
import { SeatProjectionEntity } from './seat-projection.entity.js';

export function createDataSource(url = process.env['POSTGRES_URL'] ?? 'postgres://seatlock:seatlock@localhost:15432/seatlock'): DataSource {
  return new DataSource({
    type: 'postgres',
    url,
    entities: [SeatProjectionEntity],
    synchronize: true, // Phase 1 only — real migrations land with Phase 2's persistence hardening
    logging: false,
  });
}

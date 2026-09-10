import { RejectionReason as WireReason } from '@seatlock/contracts';
import type { RejectionReason as DomainReason } from '@seatlock/domain';

const TO_WIRE: Record<DomainReason, WireReason> = {
  SEAT_NOT_AVAILABLE: WireReason.SEAT_NOT_AVAILABLE,
  SEAT_UNKNOWN: WireReason.SEAT_UNKNOWN,
  PERFORMANCE_ALREADY_SEEDED: WireReason.PERFORMANCE_ALREADY_SEEDED,
};

const FROM_WIRE: Partial<Record<WireReason, DomainReason>> = {
  [WireReason.SEAT_NOT_AVAILABLE]: 'SEAT_NOT_AVAILABLE',
  [WireReason.SEAT_UNKNOWN]: 'SEAT_UNKNOWN',
  [WireReason.PERFORMANCE_ALREADY_SEEDED]: 'PERFORMANCE_ALREADY_SEEDED',
};

export function reasonToWire(reason: DomainReason): WireReason {
  return TO_WIRE[reason];
}

export function reasonFromWire(reason: WireReason): DomainReason | undefined {
  return FROM_WIRE[reason];
}

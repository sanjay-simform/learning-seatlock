import { RejectionReason as WireReason } from '@seatlock/contracts';
import type { RejectionReason as DomainReason } from '@seatlock/domain';

const TO_WIRE: Record<DomainReason, WireReason> = {
  SEAT_NOT_AVAILABLE: WireReason.SEAT_NOT_AVAILABLE,
  SEAT_UNKNOWN: WireReason.SEAT_UNKNOWN,
  PERFORMANCE_ALREADY_SEEDED: WireReason.PERFORMANCE_ALREADY_SEEDED,
  HOLD_NOT_FOUND: WireReason.HOLD_NOT_FOUND,
  NOT_YET_EXPIRED: WireReason.NOT_YET_EXPIRED,
};

const FROM_WIRE: Partial<Record<WireReason, DomainReason>> = {
  [WireReason.SEAT_NOT_AVAILABLE]: 'SEAT_NOT_AVAILABLE',
  [WireReason.SEAT_UNKNOWN]: 'SEAT_UNKNOWN',
  [WireReason.PERFORMANCE_ALREADY_SEEDED]: 'PERFORMANCE_ALREADY_SEEDED',
  [WireReason.HOLD_NOT_FOUND]: 'HOLD_NOT_FOUND',
  [WireReason.NOT_YET_EXPIRED]: 'NOT_YET_EXPIRED',
};

export function reasonToWire(reason: DomainReason): WireReason {
  return TO_WIRE[reason];
}

export function reasonFromWire(reason: WireReason): DomainReason | undefined {
  return FROM_WIRE[reason];
}

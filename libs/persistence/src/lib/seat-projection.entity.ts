// The relational read model — see .claude/rules/decisions.md #11-12. Derived
// entirely from seatlock.events.v1; must be droppable and rebuildable with no
// data loss (.claude/rules/architecture.md invariant 1).

import { Column, Entity, PrimaryColumn } from 'typeorm';

@Entity({ name: 'seat_projection' })
export class SeatProjectionEntity {
  @PrimaryColumn('text', { name: 'performance_id' })
  performanceId!: string;

  @PrimaryColumn('text', { name: 'seat_id' })
  seatId!: string;

  @Column('text')
  section!: string;

  @Column('text', { name: 'price_tier_id' })
  priceTierId!: string;

  @Column('text')
  status!: 'AVAILABLE' | 'HELD' | 'SOLD' | 'CANCELLED';

  @Column('text', { name: 'hold_id', nullable: true })
  holdId!: string | null;
}

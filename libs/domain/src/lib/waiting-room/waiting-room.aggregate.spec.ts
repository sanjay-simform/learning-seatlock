import { describe, expect, it } from 'vitest';
import { specFor } from '../../testing/machine-spec.js';
import { activePerformances } from './waiting-room.aggregate.js';
import { waitingRoomMachine } from './waiting-room.machine.js';
import type { WaitingRoomEvent, WaitingRoomInput } from './types.js';

const spec = specFor(waitingRoomMachine);
const P = 'p1';

const join = (ticketId: string, nowMs = 1000): WaitingRoomInput => ({ type: 'JoinQueue', performanceId: P, ticketId, nowMs });
const leave = (ticketId: string): WaitingRoomInput => ({ type: 'LeaveQueue', performanceId: P, ticketId });
const tick = (o: Partial<Extract<WaitingRoomInput, { type: 'AdmitTick' }>> = {}): WaitingRoomInput => ({
  type: 'AdmitTick',
  performanceId: P,
  nowMs: 5000,
  capacity: 10,
  batchSize: 10,
  admissionTtlMs: 60_000,
  ...o,
});
const joined = (ticketId: string, seq: number): WaitingRoomEvent => ({
  type: 'QueueJoined',
  performanceId: P,
  ticketId,
  seq,
  joinedAtMs: 1000,
});
const admitted = (ticketId: string, seq: number, admittedUntilMs: number): WaitingRoomEvent => ({
  type: 'TicketAdmitted',
  performanceId: P,
  ticketId,
  seq,
  admittedUntilMs,
});
const left = (ticketId: string): WaitingRoomEvent => ({ type: 'TicketLeft', performanceId: P, ticketId });
const expired = (ticketId: string): WaitingRoomEvent => ({ type: 'AdmissionExpired', performanceId: P, ticketId });

describe('waiting room: join', () => {
  it('first join is seq 1, second seq 2', () => {
    expect(spec.given([]).when(join('a'))).toEqual([joined('a', 1)]);
    expect(spec.given([joined('a', 1)]).when(join('b'))).toEqual([joined('b', 2)]);
  });
  it('duplicate join is a no-op, even after the ticket is terminal', () => {
    expect(spec.given([joined('a', 1)]).when(join('a'))).toEqual([]);
    expect(spec.given([joined('a', 1), left('a')]).when(join('a'))).toEqual([]);
  });
});

describe('waiting room: leave', () => {
  it('WAITING and ADMITTED tickets leave', () => {
    expect(spec.given([joined('a', 1)]).when(leave('a'))).toEqual([left('a')]);
    expect(spec.given([joined('a', 1), admitted('a', 1, 9)]).when(leave('a'))).toEqual([left('a')]);
  });
  it('unknown or terminal leave is a no-op', () => {
    expect(spec.given([]).when(leave('a'))).toEqual([]);
    expect(spec.given([joined('a', 1), left('a')]).when(leave('a'))).toEqual([]);
    expect(spec.given([joined('a', 1), admitted('a', 1, 9), expired('a')]).when(leave('a'))).toEqual([]);
  });
});

describe('waiting room: admit tick', () => {
  const three = [joined('a', 1), joined('b', 2), joined('c', 3)];
  it('admits lowest seq first, up to batchSize', () => {
    expect(spec.given(three).when(tick({ batchSize: 2 }))).toEqual([
      admitted('a', 1, 65_000),
      admitted('b', 2, 65_000),
    ]);
  });
  it('is limited by remaining capacity', () => {
    expect(spec.given([...three, admitted('a', 1, 99_000)]).when(tick({ capacity: 2 }))).toEqual([
      admitted('b', 2, 65_000),
    ]);
  });
  it('skips left tickets when picking', () => {
    expect(spec.given([...three, left('a')]).when(tick({ batchSize: 1 }))).toEqual([admitted('b', 2, 65_000)]);
  });
  it('expires lapsed admissions first and reuses the freed slot in the same tick', () => {
    const given = [...three, admitted('a', 1, 5000)];
    expect(spec.given(given).when(tick({ capacity: 1 }))).toEqual([expired('a'), admitted('b', 2, 65_000)]);
  });
  it('does not expire admissions still in the future', () => {
    expect(spec.given([...three, admitted('a', 1, 5001)]).when(tick({ capacity: 1 }))).toEqual([]);
  });
  it('orders expiries by ascending seq before admissions', () => {
    const given = [...three, admitted('b', 2, 100), admitted('a', 1, 100)];
    expect(spec.given(given).when(tick({ capacity: 5 }))).toEqual([
      expired('a'),
      expired('b'),
      admitted('c', 3, 65_000),
    ]);
  });
  it('at full capacity, or batchSize 0, or unknown performance, emits nothing', () => {
    expect(spec.given([...three, admitted('a', 1, 99_000)]).when(tick({ capacity: 1 }))).toEqual([]);
    expect(spec.given(three).when(tick({ batchSize: 0 }))).toEqual([]);
    expect(spec.given([]).when(tick())).toEqual([]);
  });
});

describe('waiting room: apply is set-not-accumulate', () => {
  const m = waitingRoomMachine;
  const fold = (evs: WaitingRoomEvent[]) => evs.reduce(m.apply, m.initial);
  it('duplicated QueueJoined / TicketAdmitted leave state equal', () => {
    const base = [joined('a', 1), joined('b', 2)];
    expect(fold([...base, joined('b', 2)])).toEqual(fold(base));
    const adm = [...base, admitted('a', 1, 9)];
    expect(fold([...adm, admitted('a', 1, 9)])).toEqual(fold(adm));
  });
  it('nextSeq is max(nextSeq, seq + 1)', () => {
    expect(fold([joined('b', 2), joined('a', 1)]).performances[P]?.nextSeq).toBe(3);
  });
});

describe('waiting room: terminal tickets are never overwritten by stale facts', () => {
  const status = (evs: WaitingRoomEvent[]) =>
    evs.reduce(waitingRoomMachine.apply, waitingRoomMachine.initial).performances[P]?.tickets['a']?.status;
  const base = [joined('a', 1), admitted('a', 1, 9)];
  it('a late TicketAdmitted does not revive LEFT or EXPIRED', () => {
    expect(status([...base, left('a'), admitted('a', 1, 9)])).toBe('LEFT');
    expect(status([...base, expired('a'), admitted('a', 1, 9)])).toBe('EXPIRED');
  });
  it('LEFT and EXPIRED do not overwrite each other', () => {
    expect(status([...base, expired('a'), left('a')])).toBe('EXPIRED');
    expect(status([...base, left('a'), expired('a')])).toBe('LEFT');
  });
});

describe('activePerformances', () => {
  it('lists performances with a WAITING or ADMITTED ticket', () => {
    const other = (ticketId: string): WaitingRoomEvent => ({ ...joined(ticketId, 1), performanceId: 'p2' });
    const state = [joined('a', 1), left('a'), other('x'), { ...left('x'), performanceId: 'p2' } as WaitingRoomEvent, { ...joined('y', 2), performanceId: 'p2' } as WaitingRoomEvent].reduce(
      waitingRoomMachine.apply,
      waitingRoomMachine.initial,
    );
    expect(activePerformances(state)).toEqual(['p2']);
  });

  it('folds are independent: a previous given() never leaks into the next', () => {
    spec.given([joined('a', 1), joined('b', 2)]).when(join('c'));
    expect(spec.given([joined('x', 1)]).when(join('a'))).toEqual([expect.objectContaining({ ticketId: 'a', seq: 2 })]);
    expect(waitingRoomMachine.initial.performances).toEqual({});
  });
});

import { describe, expect, it } from 'vitest';
import { create } from '@bufbuild/protobuf';
import { JoinQueueSchema, QueueJoinedSchema, type Envelope } from '@seatlock/contracts';
import type { WaitingRoomEvent, WaitingRoomInput } from '@seatlock/domain';
import { packEnvelope, unpackEnvelope, type EnvelopeMeta } from '@seatlock/messaging';
import { decodeWaitingRoomCommand, encodeWaitingRoomCommand } from './commands.js';
import { WaitingRoomCodecError } from './errors.js';
import { decodeWaitingRoomEvent, encodeWaitingRoomEvent } from './events.js';
import { keyForWaitingRoomCommand, keyForWaitingRoomEvent } from './keys.js';

const meta: EnvelopeMeta = { correlationId: 'corr-1', causationId: 'cause-1' };
const ref = { performanceId: 'perf-1', ticketId: 't-1' };

describe('waiting-room command codec', () => {
  const commands: WaitingRoomInput[] = [
    { type: 'JoinQueue', ...ref, nowMs: 1_700_000_000_123 },
    { type: 'LeaveQueue', ...ref },
    { type: 'AdmitTick', performanceId: 'perf-1', nowMs: 1_700_000_000_456, capacity: 100, batchSize: 10, admissionTtlMs: 300_000 },
  ];
  it.each(commands)('round-trips $type', (command) => {
    const packed = encodeWaitingRoomCommand(command, meta);
    expect(packed.headers['type']).toBeDefined();
    expect(decodeWaitingRoomCommand(unpackEnvelope(packed.bytes))).toEqual(command);
    expect(keyForWaitingRoomCommand(command)).toBe('perf-1');
  });

  it('returns undefined for an unknown envelope type', () => {
    const env = { ...unpackEnvelope(encodeWaitingRoomCommand(commands[0] as WaitingRoomInput, meta).bytes), type: 'x.Unknown' } as Envelope;
    expect(decodeWaitingRoomCommand(env)).toBeUndefined();
  });

  it('throws WaitingRoomCodecError on a known type with an empty ticketId', () => {
    const env = unpackEnvelope(packEnvelope(JoinQueueSchema, create(JoinQueueSchema, { performanceId: 'perf-1' }), meta).bytes);
    expect(() => decodeWaitingRoomCommand(env)).toThrow(WaitingRoomCodecError);
  });
});

describe('waiting-room event codec', () => {
  const events: WaitingRoomEvent[] = [
    { type: 'QueueJoined', ...ref, seq: 7, joinedAtMs: 1_700_000_000_123 },
    { type: 'TicketAdmitted', ...ref, seq: 7, admittedUntilMs: 1_700_000_300_000 },
    { type: 'TicketLeft', ...ref },
    { type: 'AdmissionExpired', ...ref },
  ];
  it.each(events)('round-trips $type', (event) => {
    const packed = encodeWaitingRoomEvent(event, meta);
    expect(packed.headers['type']).toBeDefined();
    expect(decodeWaitingRoomEvent(unpackEnvelope(packed.bytes))).toEqual(event);
    expect(keyForWaitingRoomEvent(event)).toBe('perf-1');
  });

  it('returns undefined for an unknown envelope type', () => {
    const env = { ...unpackEnvelope(encodeWaitingRoomEvent(events[0] as WaitingRoomEvent, meta).bytes), type: 'x.Unknown' } as Envelope;
    expect(decodeWaitingRoomEvent(env)).toBeUndefined();
  });

  it('throws WaitingRoomCodecError on a known type with an empty performanceId', () => {
    const env = unpackEnvelope(packEnvelope(QueueJoinedSchema, create(QueueJoinedSchema, { ticketId: 't-1', seq: 1 }), meta).bytes);
    expect(() => decodeWaitingRoomEvent(env)).toThrow(WaitingRoomCodecError);
  });
});

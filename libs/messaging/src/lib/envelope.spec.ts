import { describe, expect, it } from 'vitest';
import { TicketScannedSchema } from '@seatlock/contracts';
import { create } from '@bufbuild/protobuf';
import { packEnvelope, unpackEnvelope } from './envelope.js';

const msg = create(TicketScannedSchema, { performanceId: 'p' });

describe('packEnvelope causationId', () => {
  it('omitted -> the envelope eventId, in envelope and header', () => {
    const p = packEnvelope(TicketScannedSchema, msg, { correlationId: 'c' });
    expect(unpackEnvelope(p.bytes).causationId).toBe(p.eventId);
    expect(p.headers['causationId']).toBe(p.eventId);
  });
  it('provided -> preserved', () => {
    const p = packEnvelope(TicketScannedSchema, msg, { correlationId: 'c', causationId: 'x' });
    expect(unpackEnvelope(p.bytes).causationId).toBe('x');
    expect(p.headers['causationId']).toBe('x');
  });
});

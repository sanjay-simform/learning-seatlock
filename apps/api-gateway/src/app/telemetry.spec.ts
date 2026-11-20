import 'reflect-metadata';
import { BadRequestException, HttpException, NotFoundException } from '@nestjs/common';
import { status, type ServiceError } from '@grpc/grpc-js';
import { create, fromBinary, toBinary, type MessageInitShape } from '@bufbuild/protobuf';
import {
  GetBotScoreRequestSchema, GetBotScoreResponseSchema, type GetBotScoreResponse,
} from '@seatlock/contracts';
import { describe, expect, it } from 'vitest';
import { ParseSafeIdPipe } from './safe-id.pipe.js';
import { TelemetryController } from './telemetry.controller.js';
import { TelemetryQueryService } from './telemetry-query.service.js';

type Outcome = { res: MessageInitShape<typeof GetBotScoreResponseSchema> } | { code: number };
type Cb = (err: ServiceError | null, res?: GetBotScoreResponse) => void;
interface Call { path: string; sessionId: string; deadline: Date }

// Fakes grpc-js's Client: exercises the real (de)serializers over bytes.
function fakeClient(out: Outcome) {
  const calls: Call[] = [];
  let closed = false;
  const client = {
    close: () => { closed = true; },
    makeUnaryRequest: (path: string, ser: (v: never) => Buffer, de: (b: Buffer) => GetBotScoreResponse, arg: never, opts: { deadline: Date }, cb: Cb) => {
      const sessionId = fromBinary(GetBotScoreRequestSchema, ser(arg)).sessionId;
      calls.push({ path, sessionId, deadline: opts.deadline });
      if ('code' in out) cb(Object.assign(new Error('x'), { code: out.code }) as ServiceError);
      else cb(null, de(Buffer.from(toBinary(GetBotScoreResponseSchema, create(GetBotScoreResponseSchema, out.res)))));
    },
  };
  return { calls, isClosed: () => closed, c: new TelemetryController(new TelemetryQueryService(client as never)), svc: new TelemetryQueryService(client as never) };
}

describe('GET /sessions/:id/bot-score', () => {
  it('200 maps the service response exactly', async () => {
    const { c, calls } = fakeClient({ res: { found: true, score: 87, reasons: ['HOLD_BURST'], windowStartMs: 1700000000000n } });
    const before = Date.now();
    expect(await c.botScore('s1')).toEqual({ sessionId: 's1', score: 87, reasons: ['HOLD_BURST'], windowStartMs: 1700000000000 });
    expect(calls[0]).toMatchObject({ path: '/seatlock.v1.TelemetryQuery/GetBotScore', sessionId: 's1' });
    expect(calls[0]!.deadline.getTime() - before).toBeLessThanOrEqual(2000 + 50);
  });
  it('404 on found=false', async () => {
    await expect(fakeClient({ res: { found: false } }).c.botScore('s1')).rejects.toBeInstanceOf(NotFoundException);
  });
  it.each([status.UNAVAILABLE, status.DEADLINE_EXCEEDED])('503 on grpc code %i', async (code) => {
    const e = await fakeClient({ code }).c.botScore('s1').catch((x: unknown) => x);
    expect(e).toBeInstanceOf(HttpException);
    expect((e as HttpException).getStatus()).toBe(503);
  });
  it('400 on INVALID_ARGUMENT', async () => {
    await expect(fakeClient({ code: status.INVALID_ARGUMENT }).c.botScore('s1')).rejects.toBeInstanceOf(BadRequestException);
  });
  it('502 on any other grpc error', async () => {
    const e = await fakeClient({ code: status.INTERNAL }).c.botScore('s1').catch((x: unknown) => x);
    expect((e as HttpException).getStatus()).toBe(502);
  });
  it('closes the channel on module destroy', () => {
    const f = fakeClient({ res: {} });
    f.svc.onModuleDestroy();
    expect(f.isClosed()).toBe(true);
  });
  it('ParseSafeIdPipe rejects a::b and over-long ids', () => {
    const p = new ParseSafeIdPipe();
    expect(() => p.transform('a::b')).toThrow(BadRequestException);
    expect(() => p.transform('a'.repeat(65))).toThrow(BadRequestException);
    expect(p.transform('sess-1')).toBe('sess-1');
  });
});

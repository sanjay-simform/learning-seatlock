import {
  BadGatewayException, BadRequestException, HttpException, HttpStatus, Inject, Injectable, type OnModuleDestroy,
} from '@nestjs/common';
import { status, type Client, type ServiceError } from '@grpc/grpc-js';
import { create, fromBinary, toBinary } from '@bufbuild/protobuf';
import {
  GetBotScoreRequestSchema, GetBotScoreResponseSchema, TelemetryQuery, type GetBotScoreRequest, type GetBotScoreResponse,
} from '@seatlock/contracts';

export const TELEMETRY_CLIENT = Symbol('TELEMETRY_CLIENT');
export const TELEMETRY_CALL_DEADLINE_MS = 2000;
const GET_BOT_SCORE = `/${TelemetryQuery.typeName}/${TelemetryQuery.method.getBotScore.name}`;

export function readTelemetryGrpcUrl(env: NodeJS.ProcessEnv): string {
  // 127.0.0.1, not localhost: localhost dialing timed out on the dev machine (IPv6 first).
  return env['TELEMETRY_GRPC_URL'] || '127.0.0.1:50051';
}

/**
 * The one documented synchronous hop (api-gateway -> telemetry gRPC). Types and
 * descriptors come from generated `@seatlock/contracts`; grpc-js carries the
 * bytes (no proto-loader, no runtime .proto). The channel connects lazily, so
 * the gateway boots with telemetry down.
 */
@Injectable()
export class TelemetryQueryService implements OnModuleDestroy {
  constructor(@Inject(TELEMETRY_CLIENT) private readonly client: Pick<Client, 'makeUnaryRequest' | 'close'>) {}

  getBotScore(sessionId: string): Promise<GetBotScoreResponse> {
    const req = create(GetBotScoreRequestSchema, { sessionId });
    return new Promise((resolve, reject) => {
      this.client.makeUnaryRequest(
        GET_BOT_SCORE,
        (m: GetBotScoreRequest) => Buffer.from(toBinary(GetBotScoreRequestSchema, m)),
        (b: Buffer) => fromBinary(GetBotScoreResponseSchema, b),
        req,
        { deadline: new Date(Date.now() + TELEMETRY_CALL_DEADLINE_MS) },
        (err: ServiceError | null, res?: GetBotScoreResponse) => {
          if (err) return reject(mapGrpcError(err));
          if (!res) return reject(new BadGatewayException('telemetry returned no response'));
          resolve(res);
        },
      );
    });
  }

  onModuleDestroy(): void {
    this.client.close();
  }
}

export function mapGrpcError(err: ServiceError): HttpException {
  switch (err.code) {
    case status.UNAVAILABLE:
    case status.DEADLINE_EXCEEDED:
      return new HttpException('telemetry unavailable', HttpStatus.SERVICE_UNAVAILABLE);
    case status.INVALID_ARGUMENT:
      return new BadRequestException('invalid request');
    default:
      return new BadGatewayException('telemetry error');
  }
}

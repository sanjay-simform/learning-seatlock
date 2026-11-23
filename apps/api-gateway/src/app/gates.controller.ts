import { Body, Controller, Get, Headers, HttpCode, Inject, NotFoundException, Param, Post } from '@nestjs/common';
import { ApiHeader, ApiOperation, ApiParam, ApiResponse, ApiTags } from '@nestjs/swagger';
import { newId, runWithCorrelation } from '@seatlock/logging';
import { CommandProducerService } from './command-producer.service.js';
import { GATES_CONFIG, requireGateKey, type GatesConfig } from './gate-key.js';
import { GateQueryService } from './gate-query.service.js';
import { ParseSafeIdPipe } from './safe-id.pipe.js';
import { parseSyncBody } from './scan-input.js';

@ApiTags('gates')
@ApiHeader({ name: 'X-Gate-Key', required: true })
@Controller()
export class GatesController {
  constructor(
    private readonly commands: CommandProducerService,
    private readonly gates: GateQueryService,
    @Inject(GATES_CONFIG) private readonly config: GatesConfig,
  ) {}

  private auth(key: string | undefined): void {
    if (!this.config.enabled) throw new NotFoundException();
    requireGateKey(this.config, key);
  }

  @Get('gates/public-key')
  @ApiOperation({ summary: 'Ed25519 public key (SPKI PEM) scanners use to verify ticket credentials offline' })
  publicKey(@Headers('x-gate-key') key: string | undefined) {
    this.auth(key);
    return { publicKeyPem: this.config.enabled ? this.config.publicKeyPem : '' };
  }

  @Get('performances/:id/gate-manifest')
  @ApiOperation({ summary: 'Revoked ticket ids of a performance (capped; `truncated` says so)' })
  @ApiParam({ name: 'id' })
  async manifest(@Param('id', new ParseSafeIdPipe()) performanceId: string, @Headers('x-gate-key') key: string | undefined) {
    this.auth(key);
    return this.gates.manifest(performanceId, Date.now());
  }

  @Get('performances/:id/gate-report')
  @ApiOperation({ summary: 'Reconciliation: entered count, duplicate entries, scans of revoked tickets, rejection counts (derived at read time)' })
  @ApiParam({ name: 'id' })
  async report(@Param('id', new ParseSafeIdPipe()) performanceId: string, @Headers('x-gate-key') key: string | undefined) {
    this.auth(key);
    return this.gates.report(performanceId);
  }

  @Post('gates/:gateId/sync')
  @HttpCode(202)
  @ApiOperation({ summary: 'Offline scanner sync: produces each scan as TicketScanned; the whole batch is rejected on any bad item' })
  @ApiParam({ name: 'gateId' })
  @ApiResponse({ status: 202, description: '{accepted, manifest}' })
  async sync(
    @Param('gateId', new ParseSafeIdPipe()) gateId: string,
    @Body() body: unknown,
    @Headers('x-gate-key') key: string | undefined,
  ) {
    this.auth(key);
    const now = Date.now();
    const { performanceId, facts } = parseSyncBody(gateId, body, now); // all validation before the first produce
    // Read-only; computed first so a Redis failure cannot turn already-produced scans into a 500.
    const manifest = await this.gates.manifest(performanceId, now);
    const correlationId = newId();
    await runWithCorrelation({ correlationId, causationId: correlationId }, async () => {
      // Sequential: keeps the device's order within the partition. A producer failure mid-batch rejects (no 202); the
      // already-produced prefix is retry-safe because the fold dedupes by (gateId, deviceSeq).
      for (const fact of facts) await this.commands.sendScan(fact, { correlationId });
    });
    return { accepted: facts.length, manifest };
  }
}

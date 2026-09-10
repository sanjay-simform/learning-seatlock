// pino logger, one JSON object per line, to logs/<service>.jsonl AND stdout. Every
// line carries correlationId/causationId automatically via the ALS-backed mixin —
// see correlation.ts. This is the entire "debugging" layer (no Grafana/OTel, see
// .claude/rules/decisions.md #19-20); ./x trace reads these files.

import { mkdirSync } from 'node:fs';
import pino from 'pino';
import { getCorrelationContext } from './correlation.js';

export interface LoggerOptions {
  readonly service: string;
  /** Defaults to $LOG_DIR or './logs'. */
  readonly logDir?: string;
}

export function createLogger({ service, logDir }: LoggerOptions): pino.Logger {
  const dir = logDir ?? process.env['LOG_DIR'] ?? 'logs';
  mkdirSync(dir, { recursive: true });

  const fileStream = pino.destination({ dest: `${dir}/${service}.jsonl`, mkdir: true, sync: false });

  return pino(
    {
      base: { service },
      timestamp: pino.stdTimeFunctions.isoTime,
      mixin() {
        const ctx = getCorrelationContext();
        return ctx ? { correlationId: ctx.correlationId, causationId: ctx.causationId } : {};
      },
    },
    pino.multistream([{ stream: process.stdout }, { stream: fileStream }]),
  );
}

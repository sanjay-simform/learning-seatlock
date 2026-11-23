import { createHash, createPrivateKey, createPublicKey, timingSafeEqual } from 'node:crypto';
import { UnauthorizedException } from '@nestjs/common';

const MIN_KEY_LENGTH = 32;

export type GatesConfig =
  | { readonly enabled: false }
  | { readonly enabled: true; readonly syncKey: string; readonly signingKeyPem: string; readonly publicKeyPem: string };

export const GATES_CONFIG = 'GATES_CONFIG'; // Nest injection token; module provides readGatesConfig(process.env)

/** TICKET_SIGNING_KEY is a PKCS8 Ed25519 PEM, either verbatim or base64 of the PEM (env vars cannot hold newlines easily). */
function parseSigningKey(raw: string): { pem: string; publicPem: string } {
  const pem = raw.includes('-----BEGIN') ? raw : Buffer.from(raw, 'base64').toString('utf8');
  try {
    const key = createPrivateKey(pem);
    if (key.asymmetricKeyType !== 'ed25519') throw new Error('not ed25519');
    return {
      pem: key.export({ type: 'pkcs8', format: 'pem' }).toString(),
      publicPem: createPublicKey(key).export({ type: 'spki', format: 'pem' }).toString(),
    };
  } catch {
    // Never include the key material or the parser's message in the error.
    throw new Error('TICKET_SIGNING_KEY must be an Ed25519 private key PEM (or base64 of it) when GATES_ENABLED=true');
  }
}

/** Startup validation; error text never echoes a key. */
export function readGatesConfig(env: Record<string, string | undefined>): GatesConfig {
  const flag = env['GATES_ENABLED'] ?? 'false';
  if (flag !== 'true' && flag !== 'false') throw new Error(`GATES_ENABLED must be "true" or "false", got "${flag}"`);
  if (flag === 'false') return { enabled: false };
  const syncKey = env['GATE_SYNC_KEY'];
  if (syncKey === undefined || syncKey.length < MIN_KEY_LENGTH) {
    throw new Error(`GATE_SYNC_KEY must be set to at least ${MIN_KEY_LENGTH} characters when GATES_ENABLED=true`);
  }
  const raw = env['TICKET_SIGNING_KEY'];
  if (raw === undefined || raw === '') throw new Error('TICKET_SIGNING_KEY must be set when GATES_ENABLED=true');
  const { pem, publicPem } = parseSigningKey(raw);
  return { enabled: true, syncKey, signingKeyPem: pem, publicKeyPem: publicPem };
}

const sha256 = (s: string): Buffer => createHash('sha256').update(s).digest();

/** 401 unless `given` equals the configured sync key (equal-length digests, so length never leaks or throws). */
export function requireGateKey(config: GatesConfig, given: string | string[] | undefined): void {
  if (!config.enabled || typeof given !== 'string' || !timingSafeEqual(sha256(given), sha256(config.syncKey))) {
    throw new UnauthorizedException('invalid gate key');
  }
}

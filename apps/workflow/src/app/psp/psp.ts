import { MockPsp } from './mock-psp.js';

const MAX_HOLD_TTL_SECONDS = 86_400; // same bounds as api-gateway's readHoldTtlSeconds

function readSlowDelayMs(): number {
  const raw = process.env['HOLD_TTL_SECONDS'] ?? '300';
  const ttl = Number(raw);
  if (!Number.isInteger(ttl) || ttl <= 0 || ttl > MAX_HOLD_TTL_SECONDS) {
    throw new Error(`HOLD_TTL_SECONDS must be an integer in 1..${MAX_HOLD_TTL_SECONDS}, got "${raw}"`);
  }
  return ttl * 1000 + 1000; // tok_slow results land just after hold expiry
}

// Shared by the /psp inspection endpoints and the PSP consumers (wired in Task 7).
// ponytail: module singleton.
export const SLOW_DELAY_MS = readSlowDelayMs();
export const pspSingleton = new MockPsp(SLOW_DELAY_MS);

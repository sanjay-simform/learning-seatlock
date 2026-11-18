import { MockPsp } from './mock-psp.js';

// Shared by the /psp inspection endpoints and the PSP consumers (wired in Task 7).
// ponytail: module singleton; slowDelayMs = HOLD_TTL_SECONDS*1000+1000, so tok_slow results land after hold expiry.
const ttlSeconds = Number(process.env['HOLD_TTL_SECONDS'] ?? 300);
export const SLOW_DELAY_MS = ttlSeconds * 1000 + 1000;
export const pspSingleton = new MockPsp(SLOW_DELAY_MS);

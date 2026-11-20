// Defaults are the local dev ports -- see .claude/rules/infra.md.
export const API_URL = process.env['NEXT_PUBLIC_API_URL'] ?? 'http://localhost:3000/api';
export const WS_URL = process.env['NEXT_PUBLIC_WS_URL'] ?? 'http://localhost:3001';
/** Must equal the api-gateway's HOLD_TTL_SECONDS: the API does not expose a hold's expiry, so the
 *  countdown is client-side from the moment the hold request was sent (display only; the server decides). */
export const HOLD_TTL_SECONDS = Number(process.env['NEXT_PUBLIC_HOLD_TTL_SECONDS'] ?? 300);

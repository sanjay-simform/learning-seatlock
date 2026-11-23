# ticket-credential

Gate-scan ticket credential: signed, offline-verifiable. Pure node:crypto, no infra.

- Format: `v1.<b64url(perf|ticket)>.<b64url(sig)>`.
- Ed25519 via `node:crypto`; the signature covers the `v1.<payload>` prefix (version is signed too).
- `signTicket` throws if `performanceId`/`ticketId` contain `|` (the payload separator).
- `verifyTicket` never throws: any malformed/forged input returns a failure result.
- Dedup scans by `ticketId`, NEVER by the credential string: base64url decoding is lenient, so
  several distinct strings can verify to the same ticket.
- Public API: `src/index.ts` (`signTicket`, `verifyTicket`).

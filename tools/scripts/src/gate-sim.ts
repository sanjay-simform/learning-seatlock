#!/usr/bin/env -S pnpm exec tsx
// Gate scanner simulator: one offline gate device driven over libs/gate-scanner.
// Fetches the public key + manifest, scans every credential offline (no network between scans), then syncs the
// outbox to api-gateway in batches of <= 500, acking only after a 2xx, and applies each returned manifest.
// Prints one JSON summary line. Needs api-gateway with GATES_ENABLED=true.
//
//   pnpm exec tsx tools/scripts/src/gate-sim.ts --gate-id A --performance-id P1 \
//     --credential v1.xxx --credential v1.yyy        # or --credentials-file creds.txt (one per line)
//   X-Gate-Key: --gate-key, else env GATE_SYNC_KEY (env keeps it out of `ps`).
import { readFileSync } from 'node:fs';
import { parseArgs } from 'node:util';
import { acked, applyManifest, createScanner, pendingBatch, scan, type Manifest, type ScanOutcome, type Scanner } from '@seatlock/gate-scanner';

const MAX_BATCH = 500;

const { values } = parseArgs({
  options: {
    'gateway-url': { type: 'string', default: 'http://localhost:3000/api' },
    'gate-key': { type: 'string' },
    'gate-id': { type: 'string' },
    'performance-id': { type: 'string' },
    credential: { type: 'string', multiple: true, default: [] },
    'credentials-file': { type: 'string' },
  },
});

function required(name: string, v: string | undefined): string {
  if (!v) throw new Error(`--${name} is required`);
  return v;
}

const baseUrl = values['gateway-url'].replace(/\/$/, '');
const gateKey = values['gate-key'] ?? process.env['GATE_SYNC_KEY'];
const gateId = required('gate-id', values['gate-id']);
const performanceId = required('performance-id', values['performance-id']);
const credentials = [
  ...values.credential,
  ...(values['credentials-file'] ? readFileSync(values['credentials-file'], 'utf8').split('\n').map((l) => l.trim()).filter((l) => l !== '') : []),
];
if (!gateKey) throw new Error('--gate-key or GATE_SYNC_KEY is required');
if (credentials.length === 0) throw new Error('no credentials (--credential / --credentials-file)');

async function call(method: 'GET' | 'POST', path: string, body?: unknown): Promise<unknown> {
  const res = await fetch(`${baseUrl}${path}`, {
    method,
    headers: { 'x-gate-key': gateKey as string, ...(body === undefined ? {} : { 'content-type': 'application/json' }) },
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  if (!res.ok) throw new Error(`${method} ${path} -> ${res.status} ${await res.text()}`);
  return res.json();
}

function asManifest(v: unknown): Manifest {
  const m = v as Partial<Manifest> | null;
  if (!m || !Array.isArray(m.revoked) || typeof m.generatedAtMs !== 'number') throw new Error('malformed manifest');
  return { revoked: m.revoked, generatedAtMs: m.generatedAtMs };
}

const { publicKeyPem } = (await call('GET', '/gates/public-key')) as { publicKeyPem: string };
let s: Scanner = createScanner({ gateId, publicKeyPem });
s = applyManifest(s, asManifest(await call('GET', `/performances/${encodeURIComponent(performanceId)}/gate-manifest`)));

// Offline: no network from here until the sync.
const outcomes: Record<ScanOutcome, number> = { ACCEPTED: 0, REJECTED_INVALID: 0, REJECTED_REVOKED: 0, REJECTED_DUPLICATE_LOCAL: 0 };
for (const credential of credentials) {
  let outcome: ScanOutcome;
  [s, outcome] = scan(s, credential, performanceId, Date.now());
  outcomes[outcome]++;
}

let synced = 0;
let batches = 0;
while (s.outbox.length > 0) {
  const batch = pendingBatch(s, MAX_BATCH);
  const res = (await call('POST', `/gates/${encodeURIComponent(gateId)}/sync`, {
    performanceId,
    scans: batch.map(({ deviceSeq, scannedAtMs, outcome, ticketId }) => ({ deviceSeq, scannedAtMs, outcome, ticketId })),
  })) as { accepted: number; manifest: unknown };
  // Only reached on a 2xx: a failed sync throws and leaves the outbox intact for a retry.
  s = applyManifest(acked(s, batch[batch.length - 1]?.deviceSeq ?? 0), asManifest(res.manifest));
  synced += res.accepted;
  batches++;
}

console.log(JSON.stringify({ gateId, performanceId, scanned: credentials.length, outcomes, synced, batches, revokedKnown: s.revoked.size }));

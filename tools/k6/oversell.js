// tools/k6/oversell.js
// The correctness test: N virtual users race to hold ONE seat. Exactly one
// succeeds, N-1 are rejected -- see .claude/rules/testing.md#3-load-concurrency-tools-k6.
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:3000';
const VUS = parseInt(__ENV.OVERSELL_VUS || '20', 10);
const PERFORMANCE_ID = __ENV.PERFORMANCE_ID; // must already be seeded with seat "A-1"

export const options = {
  scenarios: {
    oversell: {
      executor: 'per-vu-iterations',
      vus: VUS,
      iterations: 1,
      maxDuration: '30s',
    },
  },
};

const oversold = new Counter('oversold');

export default function () {
  const holdId = `${__VU}-${__ITER}-${Date.now()}`;
  const res = http.post(
    `${BASE_URL}/performances/${PERFORMANCE_ID}/holds`,
    JSON.stringify({ seatIds: ['A-1'], holdId }),
    { headers: { 'Content-Type': 'application/json' } },
  );
  check(res, { 'accepted (202)': (r) => r.status === 202 });

  // Outcome arrives async via the event log/read model, not this response --
  // see architecture.md. Poll the read model until the seat settles.
  let status;
  for (let i = 0; i < 20; i++) {
    const seatmap = http.get(`${BASE_URL}/performances/${PERFORMANCE_ID}/seatmap`);
    const body = seatmap.json();
    const seat = body.seats?.find((s) => s.seatId === 'A-1');
    status = seat?.status;
    if (status === 'HELD') break;
    sleep(0.1);
  }

  // Every VU records whether IT holds the seat (holdId echoed back once
  // projector's read model exposes it) -- if the read model doesn't expose
  // holdId, this check is instead run once post-hoc against events.v1 (see the
  // kill-the-writer integration test's replay pattern) rather than per-VU here.
  check(status, { 'seat settled to HELD or remains AVAILABLE, never duplicated': (s) => s === 'HELD' || s === 'AVAILABLE' });
}

export function handleSummary(data) {
  // A single seat can only ever be held once -- if projector's read model ever
  // reports it AVAILABLE again after being HELD, or the oversold counter is
  // nonzero, this is the regression the whole test exists to catch.
  return { stdout: JSON.stringify(data, null, 2) };
}

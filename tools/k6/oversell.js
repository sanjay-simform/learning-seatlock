// tools/k6/oversell.js
// The correctness test: OVERSELL_VUS users race to hold ONE seat (A-1) of a freshly seeded
// performance. HTTP only proves the commands were accepted (202); the verdict (exactly one
// SeatsHeld, N-1 rejections) is read from events.v1 by tools/scripts/src/tally-events.ts,
// driven by tools/k6/run-oversell.sh. See .claude/rules/testing.md#3-load-concurrency-tools-k6.
import http from 'k6/http';
import { check } from 'k6';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:3000/api';
const VUS = parseInt(__ENV.OVERSELL_VUS || '200', 10);
const PERFORMANCE_ID = __ENV.PERFORMANCE_ID; // seeded with seat "A-1"

export const options = {
  scenarios: {
    oversell: { executor: 'per-vu-iterations', vus: VUS, iterations: 1, maxDuration: '60s' },
  },
  thresholds: { checks: ['rate==1'] },
};

export default function () {
  const res = http.post(
    `${BASE_URL}/performances/${PERFORMANCE_ID}/holds`,
    JSON.stringify({ seatIds: ['A-1'] }),
    { headers: { 'Content-Type': 'application/json' } },
  );
  check(res, { 'accepted (202)': (r) => r.status === 202 });
}

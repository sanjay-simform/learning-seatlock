// tools/k6/onsale.js (run in Phase 9, results in roadmap.md)
// On-sale burst through the waiting room (Phase 6). Run: PERFORMANCE_ID=<id> ONSALE_VUS=200 k6 run tools/k6/onsale.js (k6 was unavailable until
// Phase 9).
//
// Each VU: POST /performances/:id/queue -> poll GET .../queue/:ticketId until admissionToken ->
// POST .../holds WITHOUT the token (must be 401) -> POST .../holds WITH X-Admission-Token on its
// own seat A-<vu> (must be 202).
// Needs: api-gateway with WAITING_ROOM_ENABLED=true + ADMISSION_SECRET, seat-writer, projector,
// workflow (ADMISSION_* env), and PERFORMANCE_ID seeded with seats A-1..A-<VUS>.
//
// Thresholds:
//   checks rate == 1            every join 202, every token-less hold 401, every tokened hold 202
//   admitted == VUS             every VU got a token before maxDuration (capacity frees via TTL/leave)
//   admission_wait_ms p(95)     time from join to token; budget = ceil(VUS / ADMISSION_BATCH) ticks
//                               + TTL waves when VUS > capacity -- default 60s, tune per profile.
// Admission ORDER (FIFO) cannot be asserted from k6 -- that is proven by the workflow e2e
// (apps/workflow/test/waiting-room.e2e.spec.ts) on the facts log.
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:3000/api';
const VUS = parseInt(__ENV.ONSALE_VUS || '50', 10);
const PERFORMANCE_ID = __ENV.PERFORMANCE_ID;
const POLL_S = parseFloat(__ENV.POLL_SECONDS || '0.25');

export const options = {
  scenarios: {
    onsale: { executor: 'per-vu-iterations', vus: VUS, iterations: 1, maxDuration: '5m' },
  },
  thresholds: {
    checks: ['rate==1'],
    admitted: [`count==${VUS}`],
    admission_wait_ms: [`p(95)<${__ENV.ADMISSION_P95_MS || '60000'}`],
  },
};

const admitted = new Counter('admitted');
const admissionWait = new Trend('admission_wait_ms', true);
const json = { headers: { 'Content-Type': 'application/json' } };

export default function () {
  const base = `${BASE_URL}/performances/${PERFORMANCE_ID}`;
  const started = Date.now();
  const joined = http.post(`${base}/queue`, '{}', json);
  if (!check(joined, { 'join 202': (r) => r.status === 202 })) return;
  const ticketId = joined.json('ticketId');

  let token;
  while (!token && Date.now() - started < 240000) {
    const res = http.get(`${base}/queue/${ticketId}`);
    token = res.status === 200 ? res.json('admissionToken') : undefined;
    if (!token) sleep(POLL_S);
  }
  if (!check(token, { 'admission token received': (t) => typeof t === 'string' && t.length > 0 })) return;
  admitted.add(1);
  admissionWait.add(Date.now() - started);

  const body = JSON.stringify({ seatIds: [`A-${__VU}`] });
  check(http.post(`${base}/holds`, body, json), { 'hold without token 401': (r) => r.status === 401 });
  const held = http.post(`${base}/holds`, body, { headers: { ...json.headers, 'X-Admission-Token': token } });
  check(held, { 'hold with token 202': (r) => r.status === 202 });
  http.del(`${base}/queue/${ticketId}`); // free the slot for the next waiter
}

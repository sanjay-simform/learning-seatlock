// tools/k6/lag.js
// Sustained write load: LAG_RATE holds/s for LAG_SECONDS, each on a distinct seat A-1..A-N of a
// performance seeded as ONE row (run-lag.sh does that). Projection lag is sampled from outside
// (`./x lag`) by run-lag.sh, since k6 cannot see Kafka. See .claude/rules/testing.md#3.
import http from 'k6/http';
import { check } from 'k6';
import exec from 'k6/execution';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:3000/api';
const RATE = parseInt(__ENV.LAG_RATE || '500', 10);
const SECONDS = parseInt(__ENV.LAG_SECONDS || '30', 10);
const PERFORMANCE_ID = __ENV.PERFORMANCE_ID;

export const options = {
  scenarios: {
    lag: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: `${SECONDS}s`,
      preAllocatedVUs: 100,
      maxVUs: 500,
    },
  },
  thresholds: { checks: ['rate==1'] },
};

export default function () {
  const seat = `A-${exec.scenario.iterationInTest + 1}`;
  const res = http.post(
    `${BASE_URL}/performances/${PERFORMANCE_ID}/holds`,
    JSON.stringify({ seatIds: [seat] }),
    { headers: { 'Content-Type': 'application/json' } },
  );
  check(res, { 'accepted (202)': (r) => r.status === 202 });
}

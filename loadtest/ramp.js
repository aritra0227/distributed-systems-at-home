// Ramp load test: increases arrival rate past the model's ceiling to find the saturation point.
//   MODEL     model to target (default gpt-4o-mini)
//   MAX_RPS   peak arrival rate (default 150)
//   DURATION  length of the ramp (default 3m)
//   HOLD      how long to hold at MAX_RPS after the ramp (default 30s)
//   CHARS       prompt length in characters (default 300)
//   OUT_TOKENS  max_tokens cap; mock output = min(CHARS/4, OUT_TOKENS), latency = time_per_out_token_ms x output (default 75)
// Priority mix: 20% high, 50% normal, 30% low.
import http from 'k6/http';
import { check } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const BASE = __ENV.BASE_URL || 'http://nginx:8080';
const MODEL = __ENV.MODEL || 'gpt-4o-mini';
const MAX_RPS = parseInt(__ENV.MAX_RPS || '150');
const DURATION = __ENV.DURATION || '3m';
const HOLD = __ENV.HOLD || '30s';
const CHARS = parseInt(__ENV.CHARS || '300');
const OUT_TOKENS = parseInt(__ENV.OUT_TOKENS || '75');
const TIMEOUT_MS = __ENV.TIMEOUT_MS || '5000';

const statusByPrio = new Counter('status_by_priority');
const queueMs = new Trend('queue_ms', true);

export const options = {
  discardResponseBodies: false,
  scenarios: {
    ramp: {
      executor: 'ramping-arrival-rate',
      startRate: 5,
      timeUnit: '1s',
      preAllocatedVUs: 200,
      maxVUs: 2000,
      stages: [
        { target: MAX_RPS, duration: DURATION },
        { target: MAX_RPS, duration: HOLD },
      ],
    },
  },
  summaryTrendStats: ['p(50)', 'p(95)', 'p(99)', 'max'],
};

const content = 'x'.repeat(CHARS);

function pickPriority() {
  const r = Math.random();
  return r < 0.2 ? 'high' : r < 0.7 ? 'normal' : 'low';
}

export default function () {
  const priority = pickPriority();
  const res = http.post(`${BASE}/v1/chat/completions`,
    JSON.stringify({ model: MODEL, max_tokens: OUT_TOKENS, messages: [{ role: 'user', content }] }),
    {
      headers: { 'Content-Type': 'application/json', 'X-Priority': priority, 'X-Timeout-Ms': TIMEOUT_MS },
      tags: { priority },
      timeout: '130s',
    });
  statusByPrio.add(1, { priority, status: String(res.status) });
  if (res.status === 200) queueMs.add(parseInt(res.headers['X-Queue-Ms'] || '0'), { priority });
  check(res, { 'status is 200 or 429': (r) => r.status === 200 || r.status === 429 });
}

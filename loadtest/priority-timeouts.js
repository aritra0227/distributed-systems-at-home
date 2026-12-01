// Tests 1-3: identical traffic (same rate, same mix, same users) against ONE model, overloaded.
// Only the X-Priority / X-Timeout-Ms headers differ between runs:
//
//   MODE=baseline  every request P1, 5s timeout
//   MODE=timeouts  every request P1; timeouts differ by class (5s / 15s / 30s)
//   MODE=priority  P0 + 5s / P1 + 15s / P2 + 30s
//
// Claim being tested: if lower-priority work is given a longer timeout, it still succeeds, and
// urgent work is protected. Each mode should beat the previous one.
//
// Env: MODEL (gpt-4o-mini), RATE arrivals/s (80, ~1.6x the model's 50 rps ceiling), DURATION (20s)
import exec from 'k6/execution';
import { CLASSES, MODES, classFor, defineGroups, send, table } from './lib.js';

const MODE = __ENV.MODE || 'baseline';
const MODEL = __ENV.MODEL || 'gpt-4o-mini';
const RATE = parseInt(__ENV.RATE || '80');
const DURATION = __ENV.DURATION || '20s';
if (!MODES[MODE]) throw new Error(`MODE must be one of ${Object.keys(MODES)}`);

defineGroups(CLASSES);

export const options = {
  discardResponseBodies: true,
  summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'],
  scenarios: {
    load: {
      executor: 'constant-arrival-rate', rate: RATE, timeUnit: '1s', duration: DURATION,
      preAllocatedVUs: 300, maxVUs: 2000, gracefulStop: '45s', // let every in-flight request finish
    },
  },
};

export default function () {
  const i = exec.scenario.iterationInTest;
  const cls = classFor(i);
  const [priority, timeoutMs] = MODES[MODE][cls];
  send(MODEL, priority, timeoutMs, `user-${i % 20}`, [cls]);
}

export function handleSummary(data) {
  const cfg = Object.entries(MODES[MODE]).map(([c, [p, t]]) => `${c}=${p}/${t / 1000}s`).join('  ');
  const out = table(`MODE=${MODE}  model=${MODEL}  ${RATE} req/s for ${DURATION}  [${cfg}]`, CLASSES, data);
  return { stdout: out, [`/scripts/results/${__ENV.TAG || MODE}.txt`]: out };
}

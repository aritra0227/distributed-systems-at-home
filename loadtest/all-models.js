// Test 4: load the whole system. Every model at ~1.5x its capacity at the same time, using the
// P0/P1/P2 + timeout policy from the priority test, with 20 users interleaved via fairness keys.
//
// Env: DURATION (15s), SCALE multiplies all rates (1.0)
import exec from 'k6/execution';
import { CLASSES, MODES, classFor, defineGroups, send, table } from './lib.js';

const DURATION = __ENV.DURATION || '15s';
const SCALE = parseFloat(__ENV.SCALE || '1');

// arrivals/s per model, ~1.5x each model's ceiling with 300-char prompts / 75 output tokens
const RATES = { 'gpt-4o-mini': 75, 'claude-sonnet': 20, 'llama-70b': 13, 'tiny-1b': 15 };
const MODELS = Object.keys(RATES);

defineGroups([...MODELS, ...CLASSES.map((c) => `all:${c}`)]);

const scenarios = {};
for (const m of MODELS) {
  scenarios[m.replace(/[^A-Za-z0-9_]/g, '_')] = {
    executor: 'constant-arrival-rate', rate: Math.max(1, Math.round(RATES[m] * SCALE)), timeUnit: '1s',
    duration: DURATION, preAllocatedVUs: 100, maxVUs: 1000, gracefulStop: '45s',
    env: { TARGET_MODEL: m },
  };
}
export const options = { discardResponseBodies: true, summaryTrendStats: ['med', 'p(95)', 'p(99)', 'max'], scenarios };

export default function () {
  const model = __ENV.TARGET_MODEL;
  const i = exec.scenario.iterationInTest;
  const cls = classFor(i);
  const [priority, timeoutMs] = MODES.priority[cls];
  send(model, priority, timeoutMs, `user-${i % 20}`, [model, `all:${cls}`]);
}

export function handleSummary(data) {
  const out = table(`ALL MODELS for ${DURATION} (P0/5s, P1/15s, P2/30s)`,
    [...MODELS, ...CLASSES.map((c) => `all:${c}`)], data);
  return { stdout: out, '/scripts/results/all-models.txt': out };
}

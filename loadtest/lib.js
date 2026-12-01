// Shared helpers for the load tests: request sender, per-group metrics, and a results table.
import http from 'k6/http';
import { Counter, Trend } from 'k6/metrics';

export const BASE = __ENV.BASE_URL || 'http://nginx:8080';
const CHARS = parseInt(__ENV.CHARS || '300');
const OUT_TOKENS = parseInt(__ENV.OUT_TOKENS || '75');
const CONTENT = 'x'.repeat(CHARS);

// Same traffic mix in every test: 20% interactive, 30% standard, 50% background.
const MIX = ['interactive', 'interactive', 'standard', 'standard', 'standard',
             'background', 'background', 'background', 'background', 'background'];
export const CLASSES = ['interactive', 'standard', 'background'];
export function classFor(i) { return MIX[i % MIX.length]; }

// What each class sends in each test: [priority, timeout_ms]. Only the headers change between tests.
export const MODES = {
  baseline: { interactive: ['P1', 5000], standard: ['P1', 5000],  background: ['P1', 5000] },
  timeouts: { interactive: ['P1', 5000], standard: ['P1', 15000], background: ['P1', 30000] },
  priority: { interactive: ['P0', 5000], standard: ['P1', 15000], background: ['P2', 30000] },
};

const safe = (s) => s.replace(/[^A-Za-z0-9_]/g, '_');
const metrics = {};

// Must be called from the init context (top level of the test script).
export function defineGroups(groups) {
  for (const g of groups) {
    const k = safe(g);
    metrics[g] = {
      sent: new Counter(`${k}_sent`), ok: new Counter(`${k}_ok`),
      timeout: new Counter(`${k}_504`), other: new Counter(`${k}_other`),
      latency: new Trend(`${k}_latency_ok`, true),
    };
  }
}

export function send(model, priority, timeoutMs, user, groups) {
  const res = http.post(`${BASE}/v1/chat/completions`,
    JSON.stringify({ model, max_tokens: OUT_TOKENS, messages: [{ role: 'user', content: CONTENT }] }),
    {
      headers: {
        'Content-Type': 'application/json', 'X-Priority': priority,
        'X-Timeout-Ms': String(timeoutMs), 'X-User-Id': user,
      },
      timeout: '60s',
    });
  for (const g of groups) {
    const m = metrics[g];
    m.sent.add(1);
    if (res.status === 200) { m.ok.add(1); m.latency.add(res.timings.duration); }
    else if (res.status === 504) m.timeout.add(1);
    else m.other.add(1);
  }
  return res;
}

const pad = (s, n) => String(s).padEnd(n);
const ms = (v) => (v === undefined ? '-' : v >= 1000 ? `${(v / 1000).toFixed(2)}s` : `${Math.round(v)}ms`);

export function table(title, groups, data) {
  const val = (name, field) => {
    const m = data.metrics[name];
    return m ? m.values[field] : undefined;
  };
  const lines = [`\n=== ${title} ===`,
    `${pad('group', 22)}${pad('sent', 7)}${pad('200', 7)}${pad('504', 7)}${pad('other', 7)}${pad('success', 9)}${pad('p50 (ok)', 10)}p99 (ok)`];
  let tSent = 0, tOk = 0;
  for (const g of groups) {
    const k = safe(g);
    const sent = val(`${k}_sent`, 'count') || 0;
    const ok = val(`${k}_ok`, 'count') || 0;
    tSent += sent; tOk += ok;
    lines.push(`${pad(g, 22)}${pad(sent, 7)}${pad(ok, 7)}${pad(val(`${k}_504`, 'count') || 0, 7)}` +
      `${pad(val(`${k}_other`, 'count') || 0, 7)}${pad(sent ? `${((100 * ok) / sent).toFixed(1)}%` : '-', 9)}` +
      `${pad(ms(val(`${k}_latency_ok`, 'med')), 10)}${ms(val(`${k}_latency_ok`, 'p(99)'))}`);
  }
  lines.push(`${pad('TOTAL', 22)}${pad(tSent, 7)}${pad(tOk, 7)}${pad('', 21)}${tSent ? `${((100 * tOk) / tSent).toFixed(1)}%` : '-'}`);
  return lines.join('\n') + '\n';
}

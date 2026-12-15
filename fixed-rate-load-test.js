// Fixed-rate (open-model) load test for SimpleSQS.
//
// Producers push at a fixed rate with k6's constant-arrival-rate executor, so the
// request rate does not drop when the server slows down. Running several rates in
// sequence shows the rate at which latency starts to rise.
//
// Consumers are a closed loop of VUs that pop and delete as fast as they can. When
// they keep up, the backlog stays flat and the end-to-end time stays low. When
// they fall behind, the end-to-end time grows for the rest of that stage.
//
// Run (start the server with request logging off for numbers you publish):
//   k6 run fixed-rate-load-test.js
//   k6 run -e RATES=5000,10000,20000,30000 -e STAGE_DURATION=60s fixed-rate-load-test.js
//
// Environment variables:
//   BASE_URL        server URL                          (default http://localhost:8080)
//   QUEUE           queue id                            (default 0)
//   RATES           comma-separated push rates, msg/s   (default 5000,10000,20000)
//   STAGE_DURATION  how long each rate is held          (default 60s)
//   GAP             pause between stages for draining   (default 20s)
//   CONSUMER_VUS    number of consumer VUs              (default 200)
//   SUMMARY_FILE    where to write the JSON summary     (default summary-<timestamp>.json)
//
// Metrics, all tagged with the stage's rate:
//   push_ms     push request latency. The cleanest measure of server cost.
//   pop_ms      pop request latency, successful pops only. Includes long-poll wait
//               when the queue is briefly empty, so it is "time to receive", not
//               pure server cost.
//   delete_ms   delete request latency.
//   e2e_ms      time from the producer sending to the consumer receiving the
//               message. Shows how long messages wait in the queue.
//   dropped_iterations (built-in, per producer scenario): pushes k6 could not
//               start because it ran out of VUs. If this is not 0, the load
//               generator could not hold the target rate and that stage's numbers
//               are not valid.

import http from 'k6/http';
import { check } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const QUEUE = parseInt(__ENV.QUEUE || '0', 10);
const RATES = (__ENV.RATES || '25000,30000,35000,40000')
  .split(',')
  .map((r) => parseInt(r.trim(), 10))
  .filter((r) => r > 0);
const STAGE_SECONDS = parseDuration(__ENV.STAGE_DURATION || '60s');
const GAP_SECONDS = parseDuration(__ENV.GAP || '20s');
const CONSUMER_VUS = parseInt(__ENV.CONSUMER_VUS || '200', 10);

const pushMs = new Trend('push_ms', true);
const popMs = new Trend('pop_ms', true);
const deleteMs = new Trend('delete_ms', true);
const e2eMs = new Trend('e2e_ms', true);

const sent = new Counter('messages_sent');
const deleted = new Counter('messages_deleted');
const pushFailed = new Counter('push_failed');
const deleteFailed = new Counter('delete_failed');
const redelivered = new Counter('messages_redelivered');

function parseDuration(s) {
  const m = /^(\d+)(ms|s|m)?$/.exec(s.trim());
  if (!m) throw new Error(`Cannot parse duration "${s}". Use forms like 500ms, 30s or 2m.`);
  const n = parseInt(m[1], 10);
  return m[2] === 'ms' ? n / 1000 : m[2] === 'm' ? n * 60 : n;
}

// One producer scenario per rate, run one after another with a gap between them
// so each stage's backlog can drain before the next stage starts.
const scenarios = {};
const thresholds = {};
RATES.forEach((rate, i) => {
  const name = `produce_${rate}`;
  scenarios[name] = {
    executor: 'constant-arrival-rate',
    rate: rate,
    timeUnit: '1s',
    duration: `${STAGE_SECONDS}s`,
    startTime: `${i * (STAGE_SECONDS + GAP_SECONDS)}s`,
    // VUs needed is about rate x latency. Allow up to 50ms of latency at the
    // target rate before k6 starts dropping iterations.
    preAllocatedVUs: Math.max(50, Math.ceil(rate / 100)),
    maxVUs: Math.max(200, Math.ceil(rate / 20)),
    exec: 'produce',
    env: { STAGE_RATE: String(rate) },
    tags: { rate: String(rate) },
  };

  // k6 only prints sub-metrics that have a threshold. These always pass; they are
  // here so each rate gets its own lines in the summary.
  for (const metric of ['push_ms', 'pop_ms', 'delete_ms', 'e2e_ms']) {
    thresholds[`${metric}{rate:${rate}}`] = ['p(99)>=0'];
  }
  for (const metric of ['messages_sent', 'messages_deleted', 'push_failed', 'delete_failed', 'messages_redelivered']) {
    thresholds[`${metric}{rate:${rate}}`] = ['count>=0'];
  }
  thresholds[`dropped_iterations{scenario:${name}}`] = ['count>=0'];
});

const totalSeconds = RATES.length * (STAGE_SECONDS + GAP_SECONDS);

scenarios.consume = {
  executor: 'constant-vus',
  vus: CONSUMER_VUS,
  duration: `${totalSeconds}s`,
  exec: 'consume',
};

export const options = {
  scenarios,
  thresholds,
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

export function produce() {
  const rate = __ENV.STAGE_RATE;
  const payload = JSON.stringify({ rate: rate, sent: Date.now() });

  const res = http.post(`${BASE_URL}/push/${QUEUE}`, payload, {
    headers: { 'Content-Type': 'application/json' },
    tags: { name: 'POST /push/:queue', rate: rate },
    responseType: 'none',
  });

  const tags = { rate: rate };
  if (res.status >= 200 && res.status < 300) {
    pushMs.add(res.timings.duration, tags);
    sent.add(1, tags);
  } else {
    pushFailed.add(1, tags);
  }
}

export function consume() {
  const res = http.get(`${BASE_URL}/pop/${QUEUE}`, {
    tags: { name: 'GET /pop/:queue' },
    timeout: '45s',
  });

  // 404 means the poll timed out with nothing to deliver. That is normal between
  // stages, so just poll again.
  if (res.status < 200 || res.status >= 300) {
    return;
  }

  const receivedAt = Date.now();
  let body;
  try {
    body = res.json();
  } catch (e) {
    return;
  }

  const data = body.data || {};
  const tags = { rate: String(data.rate || 'unknown') };

  popMs.add(res.timings.duration, tags);
  if (typeof data.sent === 'number') {
    e2eMs.add(receivedAt - data.sent, tags);
  }
  if (body.sent_count > 0) {
    // The visibility timeout ran out before this message was deleted, so it was
    // delivered again. If this is common, the consumers are too slow for the
    // queue's in_flight_time.
    redelivered.add(1, tags);
  }

  const del = http.del(`${BASE_URL}/del/${QUEUE}/${body.id}`, null, {
    headers: { 'X-Delete-Handle': body.delete_handle },
    tags: { name: 'DELETE /del/:queue/:id' },
    responseType: 'none',
  });

  if (del.status >= 200 && del.status < 300) {
    deleteMs.add(del.timings.duration, tags);
    deleted.add(1, tags);
  } else {
    deleteFailed.add(1, tags);
  }
}

export function teardown() {
  // If the queue is empty, this blocks for the queue's poll time and then gets 404.
  const res = http.get(`${BASE_URL}/pop/${QUEUE}`, { timeout: '45s' });
  check(res, { 'queue drained completely': (r) => r.status === 404 });
}

// Prints one row per rate and writes the full k6 summary as JSON.
export function handleSummary(data) {
  const m = data.metrics;
  const val = (name, stat) => {
    const metric = m[name];
    if (!metric || !metric.values || metric.values[stat] === undefined) return null;
    return metric.values[stat];
  };
  const ms = (v) => (v === null ? '-' : v < 10 ? v.toFixed(2) : v.toFixed(0));
  const n = (v) => (v === null ? '0' : String(Math.round(v)));

  const header = [
    'rate/s', 'achieved/s',
    'push p50', 'push p95', 'push p99',
    'del p95', 'del p99',
    'e2e p50', 'e2e p95', 'e2e p99',
    'sent', 'deleted', 'push fail', 'del fail', 'redeliv', 'dropped',
  ];

  const rows = RATES.map((rate) => {
    const t = `{rate:${rate}}`;
    const sentCount = val(`messages_sent${t}`, 'count');
    return [
      String(rate),
      sentCount === null ? '-' : String(Math.round(sentCount / STAGE_SECONDS)),
      ms(val(`push_ms${t}`, 'med')), ms(val(`push_ms${t}`, 'p(95)')), ms(val(`push_ms${t}`, 'p(99)')),
      ms(val(`delete_ms${t}`, 'p(95)')), ms(val(`delete_ms${t}`, 'p(99)')),
      ms(val(`e2e_ms${t}`, 'med')), ms(val(`e2e_ms${t}`, 'p(95)')), ms(val(`e2e_ms${t}`, 'p(99)')),
      n(sentCount), n(val(`messages_deleted${t}`, 'count')),
      n(val(`push_failed${t}`, 'count')), n(val(`delete_failed${t}`, 'count')),
      n(val(`messages_redelivered${t}`, 'count')),
      n(val(`dropped_iterations{scenario:produce_${rate}}`, 'count')),
    ];
  });

  const widths = header.map((h, i) => Math.max(h.length, ...rows.map((r) => r[i].length)));
  const line = (cells) => cells.map((c, i) => c.padStart(widths[i])).join('  ');

  // The teardown check is stored under a "teardown" group, so search every group.
  const findCheck = (group, name) => {
    if (!group) return null;
    const hit = (group.checks || []).find((c) => c.name === name);
    if (hit) return hit;
    for (const g of group.groups || []) {
      const found = findCheck(g, name);
      if (found) return found;
    }
    return null;
  };
  const drained = findCheck(data.root_group, 'queue drained completely');

  let text = '\nFixed-rate results (latencies in ms)\n\n';
  text += line(header) + '\n';
  text += widths.map((w) => '-'.repeat(w)).join('  ') + '\n';
  for (const r of rows) text += line(r) + '\n';
  text += '\n';
  text += 'achieved/s = successful pushes / stage duration. If it is below rate/s or\n';
  text += '"dropped" is not 0, the target rate was not held and that row is not valid.\n';
  text += 'sent should equal deleted for every row.\n';
  if (drained) {
    text += `\nQueue drained at teardown: ${drained.passes > 0 ? 'yes' : 'NO'}\n`;
  }

  const stamp = new Date().toISOString().replace(/[:.]/g, '-');
  const file = __ENV.SUMMARY_FILE || `summary-${stamp}.json`;

  return {
    stdout: text,
    [file]: JSON.stringify(data, null, 2),
  };
}

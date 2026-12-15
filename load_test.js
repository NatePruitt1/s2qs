import http from "k6/http";
import { check, sleep } from 'k6';
import exec from 'k6/execution';
import { Counter } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || "http://localhost:8080";
const QUEUE = parseInt(__ENV.QUEUE || "0", 10);
const TOTAL_MESSAGES = parseInt(__ENV.TOTAL_MESSAGES || '10000', 10);

const sentCount = new Counter('messages_sent');
const deletedCount = new Counter('messages_deleted');
const duplicateOrUnexpected = new Counter('unexpected_ids');

export const options = {
  scenarios: {
    producers: {
      executor: 'shared-iterations',
      vus: 10,
      iterations: TOTAL_MESSAGES,
      maxDuration: '1m30s',
      exec: "produce",
    },
    consumers: {
      executor: 'constant-vus',
      vus: 50,
      duration: '1m30s',
      exec: 'consume',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
  },
};

export function produce() {
  const iter = exec.scenario.iterationInTest;
  const msgId = `msg-${iter}`;
  const payload = JSON.stringify({ id: msgId });

  const res = http.post(`${BASE_URL}/push/${QUEUE}`, payload, {
    headers: { 'Content-Type': 'application/json' },
    tags: { name: 'POST /push/:queue' },
  });

  if (check(res, { 'send status 200/201': (r) => r.status === 200 || r.status === 201 })) {
    sentCount.add(1);
    console.log(`SENT:${msgId}`);
  }
}

export function consume() {
  const recvRes = http.get(`${BASE_URL}/pop/${QUEUE}`, {
    tags: { name: 'GET /pop/:queue' },
  });

  if (recvRes.status >= 300) {
    sleep(0.05);
    return;
  }

  const body = recvRes.json();

  const delRes = http.del(`${BASE_URL}/del/${QUEUE}/${body.id}`, null, {
    headers: {
      "X-Delete-Handle": body.delete_handle,
    },
    // Static name tag collapses all unique message IDs into one time series
    tags: { name: 'DELETE /del/:queue/:id' },
  });

  if (check(delRes, { 'delete status 200/204': (r) => r.status === 200 || r.status === 204 })) {
    deletedCount.add(1);
    console.log(`DELETED:${body.id}`);
  }
}

export function teardown() {
  const finalCheck = http.get(`${BASE_URL}/pop/${QUEUE}`, {
    tags: { name: 'GET /pop/:queue' },
  });
  const isDrained = finalCheck.status !== 200;

  check(isDrained, {
    'queue drained completely': (drained) => drained,
  });
}

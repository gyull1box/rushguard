import http from 'k6/http';
import { sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const waiting = new Trend('admission_wait_ms', true);
const elapsed = new Trend('buyer_elapsed_ms', true);
const reserved = new Counter('reserved');
const rejected = new Counter('unavailable');
const other = new Counter('other_errors');
const polls = new Counter('polls');

export const options = {
  scenarios: { spike: {executor:'per-vu-iterations', vus:40, iterations:1, maxDuration:'45s'} },
  summaryTrendStats: ['p(95)', 'p(99)', 'max'],
  thresholds: { iterations: ['count==40'] },
};

export default function () {
  const path = __ENV.SERVER + '/deals/' + __ENV.DEAL;
  const headers = {'X-Buyer-Id': String(__VU)};
  const start = Date.now();
  let status = 0;
  try {
    while (Date.now() - start < 30000) {
      polls.add(1);
      const ticket = http.post(path + '/queue', null, {headers, timeout:'10s'});
      if (ticket.status !== 200) return;
      const token = ticket.json('admissionId');
      if (token) {
        waiting.add(Date.now() - start);
        headers['X-Admission-Id'] = token;
        status = http.post(path + '/orders', null, {headers, timeout:'10s'}).status;
        return;
      }
      sleep(.25);
    }
  } finally {
    reserved.add(status === 200 ? 1 : 0);
    rejected.add(status === 503 ? 1 : 0);
    other.add(status === 200 || status === 503 ? 0 : 1);
    elapsed.add(Date.now() - start);
  }
}

export function handleSummary(data) {
  const m = data.metrics;
  return { [__ENV.REPORT]: JSON.stringify({
    buyers: m.iterations.values.count, reserved: m.reserved.values.count,
    order503: m.unavailable.values.count, other: m.other_errors.values.count,
    polls: m.polls.values.count, waitMs: m.admission_wait_ms.values,
    elapsedMs: m.buyer_elapsed_ms.values,
  }) };
}

import http from 'k6/http';
import exec from 'k6/execution';
import { Counter, Trend, Rate } from 'k6/metrics';

const elapsed = new Trend('checkout_ms', true);
const approved = new Rate('checkout_approved');
const completed = new Counter('checkout_count');
export const options = {
  scenarios: { shop: { executor: 'constant-arrival-rate', rate: 10, timeUnit: '1s',
    duration: '5s', preAllocatedVUs: 60, gracefulStop: '12s' } },
  summaryTrendStats: ['p(95)', 'p(99)', 'max'],
  thresholds: { dropped_iterations: ['count==0'] },
};

export default function () {
  const buyer = String(100 + exec.scenario.iterationInTest);
  const started = Date.now();
  const headers = { 'X-Buyer-Id': buyer };
  let success = false;
  try {
    const order = http.post(__ENV.SHOP + '/shop/' + __ENV.SALE + '/orders', null,
      { headers, timeout: '8s', tags: { name: 'shop_order' } });
    if (order.status !== 200) return;
    const id = order.json('orderId');
    const payment = http.post(__ENV.SHOP + '/orders/' + id + '/payments',
      JSON.stringify({ amountKrw: 10000 }), {
        headers: { ...headers, 'Content-Type': 'application/json', 'Idempotency-Key': 'shop-' + id },
        timeout: '3s', tags: { name: 'shop_payment' }
      });
    success = payment.status === 200 && payment.json('status') === 'APPROVED';
  } finally {
    elapsed.add(Date.now() - started);
    approved.add(success);
    completed.add(1);
  }
}

export function handleSummary(data) {
  const m = data.metrics;
  return { [__ENV.REPORT]: JSON.stringify({
    attempts: m.checkout_count.values.count, approved: m.checkout_approved.values.passes,
    dropped: m.dropped_iterations.values.count, latencyMs: m.checkout_ms.values
  }) };
}

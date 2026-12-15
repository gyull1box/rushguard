import http from 'k6/http';
import exec from 'k6/execution';
import { sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

const base = __ENV.BASE_URL || 'http://127.0.0.1:8080';
const deal = __ENV.DEAL || '';
const buyers = Number(__ENV.BUYERS || 120);
const vus = Number(__ENV.VUS || 40);
const profile = __ENV.PROFILE || 'burst';
const phase = __ENV.PHASE || 'payment';
const soak = profile === 'soak';
const seconds = Number(__ENV.SOAK_SECONDS || 900);
const rate = Number(__ENV.SOAK_RATE || 8);
if (!/^[1-9][0-9]{0,18}$/.test(deal) || !['queue','order','payment'].includes(phase)
    || !['burst','spike','soak'].includes(profile) || (soak && phase !== 'payment'))
  throw new Error('Check DEAL, PROFILE, PHASE');

const failures = new Rate('technical_errors');
const sold = new Counter('sold_out');
const throttled = new Counter('throttled');
const deferred = new Counter('deferred');
const approved = new Counter('approved_sync');
const reserved = new Counter('reserved');
const admitted = new Counter('admitted');
const registered = new Counter('registered');
const latency = new Trend('order_ms', true);
const wait = new Trend('admission_ms', true);
const payment = new Trend('payment_ms', true);
const peak = Number(__ENV.PEAK || 80);
const checkout = soak ? new Trend('checkout_ms', true) : null;
const early = soak ? new Trend('early_checkout_ms', true) : null;
const late = soak ? new Trend('late_checkout_ms', true) : null;
const windows = {};
if (soak) {
  for (const window of ['early', 'late'])
    for (const phase of ['admission', 'order', 'payment'])
      windows[window + '_' + phase + '_ms'] = new Trend(window + '_' + phase + '_ms', true);
}
const scenarios = soak ? {
  soak: { executor:'constant-arrival-rate', rate, timeUnit:'1s', duration:seconds+'s',
    preAllocatedVUs:vus, gracefulStop:'45s' },
} : profile === 'burst' ? {
  burst: { executor: 'shared-iterations', iterations: buyers, vus, maxDuration: '90s' },
} : {
  spike: { executor: 'ramping-arrival-rate', startRate: 1, timeUnit: '1s',
    preAllocatedVUs: vus, maxVUs: Number(__ENV.MAX_VUS || Math.max(vus, 200)),
    stages: [{ duration: '4s', target: 5 }, { duration: '1s', target: peak },
      { duration: '5s', target: peak }, { duration: '4s', target: 2 }] },
};
export const options = {
  scenarios, summaryTrendStats: ['avg','med','p(95)','p(99)','max'],
  systemTags: ['status','method','name','scenario','expected_response','error_code'],
  thresholds: {
    technical_errors: ['rate==0'],
    ...(__ENV.MIN_RESERVED_TPS && phase !== 'queue' ? {reserved: ['rate>=' + Number(__ENV.MIN_RESERVED_TPS)]} : {}),
    ...(__ENV.MIN_QUEUE_RPS ? {registered: ['rate>=' + Number(__ENV.MIN_QUEUE_RPS)]} : {}),
    ...(phase === 'queue' ? {} : {order_ms: ['p(95)<300','p(99)<1000']}),
    ...(profile !== 'burst' ? {dropped_iterations: ['count==0']} : {iterations: ['count==' + buyers]}),
    ...(soak ? {checkout_ms:['p(95)<500','p(99)<1500'], reserved:['count>=' + (seconds*rate-1)]} : {}),
  },
};

function runBuyer(window) {
  const buyer = String(exec.scenario.iterationInTest + 1);
  const headers = {'X-Buyer-Id': buyer};
  const request = (path, name, payload, expected) => http.post(base + path, payload, {
    headers, tags: {name}, timeout: '10s', responseCallback: http.expectedStatuses(...expected),
  });
  const start = Date.now();
  let token, joined = false;
  while (Date.now() - start < 30000) {
    const q = request('/deals/' + deal + '/queue','queue',null,[200,429]);
    if (q.status === 429) throttled.add(1);
    else if (q.status !== 200) return false;
    else {
      if (!joined) registered.add(1);
      joined = true;
      if (phase === 'queue') return true;
      if ((token = q.json('admissionId'))) break;
    }
    sleep(0.21 + Math.random() * 0.05);
  }
  if (!token) return false;
  wait.add(Date.now()-start);
  if (window) windows[window + '_admission_ms'].add(Date.now()-start);
  admitted.add(1);
  headers['X-Admission-Id'] = token;
  const order = request('/deals/' + deal + '/orders','order',null,[200,409]);
  if (order.status === 409 && order.json('detail') === 'SOLD_OUT') {
    sold.add(1);
    return true;
  }
  if (order.status !== 200 || !order.json('orderId')) return false;
  latency.add(order.timings.duration);
  if (window) windows[window + '_order_ms'].add(order.timings.duration);
  reserved.add(1);
  if (phase === 'order') return true;
  headers['Content-Type'] = 'application/json';
  headers['Idempotency-Key'] = 'load-' + deal + '-' + buyer;
  const resp = request('/orders/' + order.json('orderId') + '/payments','payment',
    JSON.stringify({amountKrw:order.json('priceKrw')}),[200,202]);
  payment.add(resp.timings.duration);
  if (window) windows[window + '_payment_ms'].add(resp.timings.duration);
  if (resp.status === 202 && ['UNKNOWN','PENDING'].includes(resp.json('status'))) deferred.add(1);
  else if (resp.status === 200 && resp.json('status') === 'APPROVED') approved.add(1);
  else return false;
  return true;
}

export default function () {
  let ok = false;
  const start = Date.now();
  const progress = soak ? (start - exec.scenario.startTime) / (seconds * 1000) : 0;
  const window = !soak ? null : progress < .2 ? 'early' : progress >= .8 ? 'late' : null;
  try { ok = runBuyer(window); } finally {
    failures.add(!ok);
    if (soak) {
      const duration = Date.now()-start;
      checkout.add(duration);
      if (progress < .2) early.add(duration);
      if (progress >= .8) late.add(duration);
    }
  }
}

export function handleSummary(data) {
  const report = {deal, phase, profile, durationMs:data.state.testRunDurationMs};
  for (const name of ['iterations','dropped_iterations','technical_errors','registered','admitted','reserved',
      'approved_sync','deferred','throttled','sold_out','admission_ms','order_ms','payment_ms',
      ...(soak ? ['checkout_ms','early_checkout_ms','late_checkout_ms', ...Object.keys(windows)] : [])]) {
    report[name] = data.metrics[name] ? data.metrics[name].values : {};
  }
  const text = JSON.stringify(report, null, 2) + '\n';
  return __ENV.REPORT ? {stdout:text,[__ENV.REPORT]:text} : {stdout:text};
}

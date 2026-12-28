import http from 'k6/http';
import { check } from 'k6';
import { SharedArray } from 'k6/data';
import { Counter } from 'k6/metrics';
import { getToken } from './lib/auth.js';

const seedData = new SharedArray('seed', function () {
  return [JSON.parse(open('/data/seed-data.json'))];
});

const API_BASE = __ENV.API_BASE || 'http://host.docker.internal:18080';
const CUSTOMER_PASSWORD = __ENV.LOAD_CUSTOMER_PASSWORD;

const dupBatchMatched = new Counter('idempotency_batches_all_same_order');
const dupBatchMismatched = new Counter('idempotency_batches_mismatched');

export const options = {
  scenarios: {
    idempotency_duplicates: {
      executor: 'per-vu-iterations',
      vus: 10,
      iterations: 5,
      maxDuration: '2m',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<500', 'p(99)<1200'],
    checks: ['rate>0.99'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

export function setup() {
  if (!CUSTOMER_PASSWORD) {
    throw new Error('LOAD_CUSTOMER_PASSWORD env var is required');
  }
}

export default function () {
  const seed = seedData[0];
  const regularProducts = seed.products.filter((p) => !p.isFlashSale);
  const product = regularProducts[(__VU + __ITER) % regularProducts.length];
  const email = seed.customerEmails[(__VU - 1) % seed.customerEmails.length];
  const token = getToken(API_BASE, email, CUSTOMER_PASSWORD);
  if (!token) {
    check({ ok: false }, { 'idempotency auth ok': (x) => x.ok });
    return;
  }

  const idemKey = `idem-${__VU}-${__ITER}-${Date.now()}`;
  const body = JSON.stringify({ items: [{ productId: product.id, quantity: 1 }] });
  const headers = {
    'Content-Type': 'application/json',
    Authorization: `Bearer ${token}`,
    'Idempotency-Key': idemKey,
  };

  // Send 10 concurrent identical requests with the exact same (user, Idempotency-Key).
  const reqs = [];
  for (let i = 0; i < 10; i++) {
    reqs.push(['POST', `${API_BASE}/api/v1/orders`, body, { headers, tags: { endpoint: 'order_idempotency_dup' } }]);
  }
  const responses = http.batch(reqs);
  const ids = new Set();
  let statusesOk = true;
  for (const r of responses) {
    const ok = (r.status === 201 || r.status === 200);
    if (!ok) statusesOk = false;
    check(r, { 'dup status 201 or 200': (resp) => resp.status === 201 || resp.status === 200 });
    const statusVal = r.json('status');
    if (r.status === 201) {
      check(r, { '201 is PENDING_PAYMENT': () => statusVal === 'PENDING_PAYMENT' });
    } else if (r.status === 200) {
      check(r, { '200 replay is PENDING_PAYMENT or CONFIRMED': () => statusVal === 'PENDING_PAYMENT' || statusVal === 'CONFIRMED' });
    }
    const id = r.json('id');
    if (id) ids.add(id);
  }

  const singleId = statusesOk && ids.size === 1;
  if (singleId) {
    dupBatchMatched.add(1);
  } else {
    dupBatchMismatched.add(1);
  }
  check({ singleId }, { 'all 10 parallel requests returned same order id': (x) => x.singleId });
}

import http from 'k6/http';
import { check, sleep } from 'k6';
import { SharedArray } from 'k6/data';
import { Trend, Counter } from 'k6/metrics';
import { requestWithAuthRetry } from './lib/auth.js';

const seedData = new SharedArray('seed', function () {
  return [JSON.parse(open('/data/seed-data.json'))];
});

const API_BASE = __ENV.API_BASE || 'http://host.docker.internal:18080';
const CUSTOMER_PASSWORD = __ENV.LOAD_CUSTOMER_PASSWORD;

const orderConfirmDuration = new Trend('order_confirm_duration', true);
const ordersConfirmed = new Counter('orders_confirmed');
const ordersTimedOutWaiting = new Counter('orders_confirm_poll_timeout');

export const options = {
  scenarios: {
    full_order_flow: {
      executor: 'ramping-vus',
      startVUs: 0,
      stages: [
        { duration: '10s', target: 10 },
        { duration: '30s', target: 10 },
        { duration: '30s', target: 20 },
        { duration: '10s', target: 0 },
      ],
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    'http_req_duration{endpoint:cart_checkout}': ['p(95)<500', 'p(99)<1200'],
    order_confirm_duration: ['p(95)<15000', 'p(99)<30000'],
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

  const putRes = requestWithAuthRetry(
    (token) =>
      http.put(
        `${API_BASE}/api/v1/cart/items/${product.id}`,
        JSON.stringify({ quantity: 1 }),
        {
          headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${token}` },
          tags: { endpoint: 'cart_put' },
        }
      ),
    API_BASE,
    email,
    CUSTOMER_PASSWORD
  );
  check(putRes, { 'cart put 200': (r) => r.status === 200 });

  const startedAt = Date.now();
  const idemKey = `flow-${__VU}-${__ITER}-${startedAt}`;
  const checkoutRes = requestWithAuthRetry(
    (token) =>
      http.post(`${API_BASE}/api/v1/cart/checkout`, null, {
        headers: { Authorization: `Bearer ${token}`, 'Idempotency-Key': idemKey },
        tags: { endpoint: 'cart_checkout' },
      }),
    API_BASE,
    email,
    CUSTOMER_PASSWORD
  );
  const createdOk = check(checkoutRes, {
    'checkout 201 PENDING_PAYMENT': (r) => r.status === 201 && r.json('status') === 'PENDING_PAYMENT',
  });
  if (!createdOk) {
    return;
  }

  const orderId = checkoutRes.json('id');
  let confirmed = false;
  for (let attempt = 0; attempt < 60; attempt++) {
    sleep(1);
    const getRes = requestWithAuthRetry(
      (token) =>
        http.get(`${API_BASE}/api/v1/orders/${orderId}`, {
          headers: { Authorization: `Bearer ${token}` },
          tags: { endpoint: 'order_poll' },
        }),
      API_BASE,
      email,
      CUSTOMER_PASSWORD
    );
    if (getRes.status === 200 && getRes.json('status') === 'CONFIRMED') {
      orderConfirmDuration.add(Date.now() - startedAt);
      ordersConfirmed.add(1);
      confirmed = true;
      break;
    }
  }
  if (!confirmed) {
    ordersTimedOutWaiting.add(1);
  }
  check({ confirmed }, { 'order reached CONFIRMED': (x) => x.confirmed === true });
  sleep(0.2);
}

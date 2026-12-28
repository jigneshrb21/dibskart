import http from 'k6/http';
import { check, sleep } from 'k6';
import { SharedArray } from 'k6/data';
import { requestWithAuthRetry } from './lib/auth.js';

const seedData = new SharedArray('seed', function () {
  return [JSON.parse(open('/data/seed-data.json'))];
});

const API_BASE = __ENV.API_BASE || 'http://host.docker.internal:18080';
const MGMT_BASE = __ENV.MGMT_BASE || 'http://host.docker.internal:19091';
const CUSTOMER_PASSWORD = __ENV.LOAD_CUSTOMER_PASSWORD;

export const options = {
  scenarios: {
    smoke: {
      executor: 'constant-vus',
      vus: 2,
      duration: '30s',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.005'],
    http_req_duration: ['p(95)<300', 'p(99)<750'],
    checks: ['rate>0.999'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

export function setup() {
  if (!CUSTOMER_PASSWORD) {
    throw new Error('LOAD_CUSTOMER_PASSWORD env var is required');
  }
  const health = http.get(`${MGMT_BASE}/actuator/health`, { tags: { endpoint: 'mgmt_health' } });
  check(health, { 'mgmt health 200 UP': (r) => r.status === 200 && r.body.includes('"UP"') });
  return { ok: true };
}

export default function () {
  const seed = seedData[0];
  const regularProducts = seed.products.filter((p) => !p.isFlashSale);
  const product = regularProducts[(__VU + __ITER) % regularProducts.length];
  const email = seed.customerEmails[(__VU - 1) % seed.customerEmails.length];

  const listRes = http.get(`${API_BASE}/api/v1/products?page=0&size=20`, {
    tags: { endpoint: 'catalog_list' },
  });
  check(listRes, { 'catalog list 200': (r) => r.status === 200 });

  const detailRes = http.get(`${API_BASE}/api/v1/products/${product.id}`, {
    tags: { endpoint: 'catalog_detail' },
  });
  check(detailRes, { 'catalog detail 200': (r) => r.status === 200 });

  const putCartRes = requestWithAuthRetry(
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
  check(putCartRes, { 'cart put 200': (r) => r.status === 200 });

  const idemKey = `smoke-${__VU}-${__ITER}-${Date.now()}`;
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

  if (createdOk) {
    const orderId = checkoutRes.json('id');
    const orderRes = requestWithAuthRetry(
      (token) =>
        http.get(`${API_BASE}/api/v1/orders/${orderId}`, {
          headers: { Authorization: `Bearer ${token}` },
          tags: { endpoint: 'order_get' },
        }),
      API_BASE,
      email,
      CUSTOMER_PASSWORD
    );
    check(orderRes, { 'order get 200': (r) => r.status === 200 });
  }

  const historyRes = requestWithAuthRetry(
    (token) =>
      http.get(`${API_BASE}/api/v1/orders?page=0&size=10`, {
        headers: { Authorization: `Bearer ${token}` },
        tags: { endpoint: 'order_history' },
      }),
    API_BASE,
    email,
    CUSTOMER_PASSWORD
  );
  check(historyRes, { 'order history 200': (r) => r.status === 200 });

  const notifRes = requestWithAuthRetry(
    (token) =>
      http.get(`${API_BASE}/api/v1/notifications?page=0&size=10`, {
        headers: { Authorization: `Bearer ${token}` },
        tags: { endpoint: 'notifications_list' },
      }),
    API_BASE,
    email,
    CUSTOMER_PASSWORD
  );
  check(notifRes, { 'notifications list 200': (r) => r.status === 200 });

  sleep(0.5);
}

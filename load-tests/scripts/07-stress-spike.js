import http from 'k6/http';
import { check, sleep } from 'k6';
import { SharedArray } from 'k6/data';
import { requestWithAuthRetry } from './lib/auth.js';

const seedData = new SharedArray('seed', function () {
  return [JSON.parse(open('/data/seed-data.json'))];
});

const API_BASE = __ENV.API_BASE || 'http://host.docker.internal:18080';
const CUSTOMER_PASSWORD = __ENV.LOAD_CUSTOMER_PASSWORD;

const SEARCH_TERMS = ['LD', 'Load', 'Item', '001', '010', '020'];

export const options = {
  scenarios: {
    stress_ramp: {
      executor: 'ramping-vus',
      startVUs: 0,
      stages: [
        { duration: '20s', target: 50 },
        { duration: '20s', target: 100 },
        { duration: '30s', target: 200 },
        { duration: '30s', target: 300 },
        { duration: '15s', target: 0 },
      ],
    },
    spike: {
      executor: 'ramping-vus',
      startTime: '2m',
      startVUs: 0,
      stages: [
        { duration: '5s', target: 350 },
        { duration: '20s', target: 350 },
        { duration: '10s', target: 0 },
      ],
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.05'],
    http_req_duration: ['p(95)<1500', 'p(99)<3000'],
    checks: ['rate>0.95'],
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
  const bucket = __ITER % 20;

  if (bucket < 14) {
    // 70% cached catalog reads
    const res = bucket % 2 === 0
      ? http.get(`${API_BASE}/api/v1/products?page=0&size=20`, { tags: { endpoint: 'catalog_list' } })
      : http.get(`${API_BASE}/api/v1/products/${product.id}`, { tags: { endpoint: 'catalog_detail' } });
    check(res, { 'catalog read 200': (r) => r.status === 200 });
  } else if (bucket < 17) {
    // 15% uncached search
    const term = SEARCH_TERMS[(__VU + __ITER) % SEARCH_TERMS.length];
    const res = http.get(`${API_BASE}/api/v1/products?q=${term}&minPrice=500&maxPrice=6000&page=0&size=20`, {
      tags: { endpoint: 'catalog_search_uncached' },
    });
    check(res, { 'uncached search 200': (r) => r.status === 200 });
  } else {
    // 15% cart put + checkout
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
    if (putRes.status === 200) {
      const idemKey = `stress-${__VU}-${__ITER}-${Date.now()}`;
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
      check(checkoutRes, { 'checkout 201 PENDING_PAYMENT': (r) => r.status === 201 && r.json('status') === 'PENDING_PAYMENT' });
    }
  }
  sleep(0.05);
}

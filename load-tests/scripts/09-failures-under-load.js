import http from 'k6/http';
import { check, sleep } from 'k6';
import { SharedArray } from 'k6/data';
import { requestWithAuthRetry } from './lib/auth.js';

const seedData = new SharedArray('seed', function () {
  return [JSON.parse(open('/data/seed-data.json'))];
});

const API_BASE = __ENV.API_BASE || 'http://host.docker.internal:18080';
const CUSTOMER_PASSWORD = __ENV.LOAD_CUSTOMER_PASSWORD;
const MODE = __ENV.FAILURE_MODE || 'redis';
const DURATION = __ENV.FAILURE_DURATION || '50s';

export const options = {
  scenarios: {
    failure_load: {
      executor: 'constant-vus',
      vus: 10,
      duration: DURATION,
    },
  },
  thresholds: MODE === 'redis'
    ? {
        'http_req_failed{endpoint:catalog_list}': ['rate<0.01'],
        'http_req_failed{endpoint:catalog_detail}': ['rate<0.01'],
        checks: ['rate>0.99'],
      }
    : MODE === 'kafka'
    ? {
        'http_req_failed{endpoint:cart_checkout}': ['rate<0.02'],
        checks: ['rate>0.98'],
      }
    : {
        // App restart intentionally drops in-flight requests while the JVM restarts;
        // recovery is verified via post-restart probes, drain, and SQL conservation.
        http_req_duration: ['p(95)<2000'],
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

  const listRes = http.get(`${API_BASE}/api/v1/products?page=0&size=20`, { tags: { endpoint: 'catalog_list' } });
  check(listRes, { 'catalog list 200': (r) => r.status === 200 });

  const detailRes = http.get(`${API_BASE}/api/v1/products/${product.id}`, { tags: { endpoint: 'catalog_detail' } });
  check(detailRes, { 'catalog detail 200': (r) => r.status === 200 });

  if (MODE === 'kafka' || MODE === 'app_restart' || __ITER % 3 === 0) {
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
      const idemKey = `fail-${MODE}-${__VU}-${__ITER}-${Date.now()}`;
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
      check(checkoutRes, {
        'checkout 201 PENDING_PAYMENT': (r) => r.status === 201 && r.json('status') === 'PENDING_PAYMENT',
      });
    }
  }

  sleep(0.3);
}

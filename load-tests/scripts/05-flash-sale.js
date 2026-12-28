import http from 'k6/http';
import { check } from 'k6';
import { SharedArray } from 'k6/data';
import { Counter } from 'k6/metrics';
import { requestWithAuthRetry, getToken } from './lib/auth.js';

const seedData = new SharedArray('seed', function () {
  return [JSON.parse(open('/data/seed-data.json'))];
});

const API_BASE = __ENV.API_BASE || 'http://host.docker.internal:18080';
const CUSTOMER_PASSWORD = __ENV.LOAD_CUSTOMER_PASSWORD;

const fsAccepted = new Counter('flash_sale_accepted_201');
const fsSoldOut = new Counter('flash_sale_sold_out_409');
const fsUserLimit = new Counter('flash_sale_user_limit_409');
const fsInsufficientStock = new Counter('flash_sale_insufficient_stock_409');
const fsUnexpected = new Counter('flash_sale_unexpected_response');

export const options = {
  scenarios: {
    flash_sale_burst: {
      executor: 'per-vu-iterations',
      vus: 120,
      iterations: 3,
      maxDuration: '2m',
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<2000', 'p(99)<5000'],
    checks: ['rate>0.99'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

const expectedOrderStatuses = http.expectedStatuses(201, 409);

export function setup() {
  if (!CUSTOMER_PASSWORD) {
    throw new Error('LOAD_CUSTOMER_PASSWORD env var is required');
  }
  const seed = seedData[0];
  if (!seed.flashSale || !seed.flashSale.productId) {
    throw new Error('seed-data.json missing flashSale.productId');
  }
  // Pre-verify the first user can login.
  const tok = getToken(API_BASE, seed.customerEmails[0], CUSTOMER_PASSWORD);
  if (!tok) {
    throw new Error('Failed to authenticate first customer in setup()');
  }
}

export default function () {
  const seed = seedData[0];
  const email = seed.customerEmails[(__VU - 1) % seed.customerEmails.length];
  const flashProductId = seed.flashSale.productId;
  const idemKey = `fs-${__VU}-${__ITER}-${Date.now()}`;

  const res = requestWithAuthRetry(
    (token) =>
      http.post(
        `${API_BASE}/api/v1/orders`,
        JSON.stringify({ items: [{ productId: flashProductId, quantity: 1 }] }),
        {
          headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${token}`, 'Idempotency-Key': idemKey },
          tags: { endpoint: 'flash_sale_order' },
          responseCallback: expectedOrderStatuses,
        }
      ),
    API_BASE,
    email,
    CUSTOMER_PASSWORD
  );

  if (res.status === 201 && res.json('status') === 'PENDING_PAYMENT') {
    fsAccepted.add(1);
    check(res, { 'flash sale valid response': () => true });
  } else if (res.status === 409) {
    const code = res.json('code');
    if (code === 'FLASH_SALE_SOLD_OUT') {
      fsSoldOut.add(1);
      check(res, { 'flash sale valid response': () => true });
    } else if (code === 'FLASH_SALE_USER_LIMIT_EXCEEDED') {
      fsUserLimit.add(1);
      check(res, { 'flash sale valid response': () => true });
    } else if (code === 'INSUFFICIENT_STOCK') {
      fsInsufficientStock.add(1);
      check(res, { 'flash sale valid response': () => true });
    } else {
      fsUnexpected.add(1);
      check(res, { 'flash sale valid response': () => false });
    }
  } else {
    fsUnexpected.add(1);
    check(res, { 'flash sale valid response': () => false });
  }
}

import http from 'k6/http';
import { check } from 'k6';
import { SharedArray } from 'k6/data';

const seedData = new SharedArray('seed', function () {
  return [JSON.parse(open('/data/seed-data.json'))];
});

const API_BASE = __ENV.API_BASE || 'http://host.docker.internal:18080';

export const options = {
  scenarios: {
    cached_reads: {
      executor: 'ramping-arrival-rate',
      startRate: 200,
      timeUnit: '1s',
      preAllocatedVUs: 200,
      maxVUs: 800,
      stages: [
        { target: 500, duration: '15s' },
        { target: 1500, duration: '15s' },
        { target: 3000, duration: '15s' },
        { target: 5000, duration: '15s' },
        { target: 7500, duration: '15s' },
        { target: 10000, duration: '15s' },
      ],
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<100', 'p(99)<250'],
    checks: ['rate>0.99'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

export function setup() {
  const seed = seedData[0];
  const regularProducts = seed.products.filter((p) => !p.isFlashSale);
  // Warm Redis catalog list and detail cache before measurement starts.
  http.get(`${API_BASE}/api/v1/products?page=0&size=20`);
  for (const p of regularProducts) {
    http.get(`${API_BASE}/api/v1/products/${p.id}`);
  }
  return { count: regularProducts.length };
}

export default function () {
  const seed = seedData[0];
  const regularProducts = seed.products.filter((p) => !p.isFlashSale);
  if ((__ITER % 2) === 0) {
    const res = http.get(`${API_BASE}/api/v1/products?page=0&size=20`, {
      tags: { endpoint: 'catalog_list_cached' },
    });
    check(res, { 'cached list 200': (r) => r.status === 200 });
  } else {
    const product = regularProducts[(__VU + __ITER) % regularProducts.length];
    const res = http.get(`${API_BASE}/api/v1/products/${product.id}`, {
      tags: { endpoint: 'catalog_detail_cached' },
    });
    check(res, { 'cached detail 200': (r) => r.status === 200 });
  }
}

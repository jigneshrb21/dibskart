import http from 'k6/http';
import { check, sleep } from 'k6';

const API_BASE = __ENV.API_BASE || 'http://host.docker.internal:18080';

const SEARCH_TERMS = ['LD', 'Load', 'Item', '001', '005', '010', '015', '020', 'Flash', 'Deal'];

export const options = {
  scenarios: {
    uncached_search: {
      executor: 'ramping-vus',
      startVUs: 0,
      stages: [
        { duration: '15s', target: 20 },
        { duration: '30s', target: 20 },
        { duration: '30s', target: 50 },
        { duration: '10s', target: 0 },
      ],
    },
  },
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<300', 'p(99)<750'],
    checks: ['rate>0.99'],
  },
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

export default function () {
  const term = SEARCH_TERMS[(__VU + __ITER) % SEARCH_TERMS.length];
  const minPrice = 500 + ((__ITER % 5) * 200);
  const maxPrice = 6000 + ((__ITER % 4) * 500);
  const url = `${API_BASE}/api/v1/products?q=${encodeURIComponent(term)}&minPrice=${minPrice}&maxPrice=${maxPrice}&page=0&size=20`;
  const res = http.get(url, { tags: { endpoint: 'catalog_search_uncached' } });
  check(res, {
    'uncached search 200': (r) => r.status === 200,
    'has items array': (r) => Array.isArray(r.json('items')),
  });
  sleep(0.05);
}

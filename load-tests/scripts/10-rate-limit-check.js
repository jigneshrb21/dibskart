import http from 'k6/http';
import { check } from 'k6';
import { SharedArray } from 'k6/data';
import { login } from './lib/auth.js';

const seedData = new SharedArray('seed', function () {
  return [JSON.parse(open('/data/seed-data.json'))];
});

const API_BASE = __ENV.API_BASE || 'http://host.docker.internal:18080';
const CUSTOMER_PASSWORD = __ENV.LOAD_CUSTOMER_PASSWORD;

export const options = {
  scenarios: {
    rate_limit_check: {
      executor: 'per-vu-iterations',
      vus: 1,
      iterations: 1,
      maxDuration: '1m',
    },
  },
  thresholds: {
    checks: ['rate==1'],
  },
};

export default function () {
  if (!CUSTOMER_PASSWORD) {
    throw new Error('LOAD_CUSTOMER_PASSWORD env var is required');
  }
  const seed = seedData[0];
  const product = seed.products.filter((p) => !p.isFlashSale)[0];
  const email = seed.customerEmails[0];

  // 1. Login per-email rate limit (default: 5 / 60s)
  const targetEmail = `rl-k6-login-${Date.now()}@dibskart.load`;
  let login429 = 0;
  let loginRetryAfterOk = false;
  for (let i = 0; i < 8; i++) {
    const res = http.post(
      `${API_BASE}/api/v1/auth/login`,
      JSON.stringify({ email: targetEmail, password: `probe-${Date.now()}-${i}-${Math.random().toString(36).slice(2)}` }),
      {
        headers: { 'Content-Type': 'application/json' },
        tags: { endpoint: 'rl_login' },
        responseCallback: http.expectedStatuses(401, 429),
      }
    );
    if (res.status === 429) {
      login429++;
      const ra = Number(res.headers['Retry-After'] || res.headers['retry-after'] || '0');
      if (ra >= 1) loginRetryAfterOk = true;
    }
  }
  check({ login429, loginRetryAfterOk }, {
    'login rate limit returned 429': (x) => x.login429 >= 1,
    'login 429 included Retry-After >= 1': (x) => x.loginRetryAfterOk,
  });

  // 2. Register per-IP rate limit (default: 5 / 60s)
  let reg429 = 0;
  let regRetryAfterOk = false;
  for (let i = 0; i < 8; i++) {
    const res = http.post(
      `${API_BASE}/api/v1/auth/register`,
      JSON.stringify({ email: `rl-k6-reg-${Date.now()}-${i}@dibskart.load`, password: CUSTOMER_PASSWORD }),
      {
        headers: { 'Content-Type': 'application/json' },
        tags: { endpoint: 'rl_register' },
        responseCallback: http.expectedStatuses(201, 429),
      }
    );
    if (res.status === 429) {
      reg429++;
      const ra = Number(res.headers['Retry-After'] || res.headers['retry-after'] || '0');
      if (ra >= 1) regRetryAfterOk = true;
    }
  }
  check({ reg429, regRetryAfterOk }, {
    'register rate limit returned 429': (x) => x.reg429 >= 1,
    'register 429 included Retry-After >= 1': (x) => x.regRetryAfterOk,
  });

  // 3. Checkout / order per-user rate limit (default: 10 / 60s) — authenticate via a DIFFERENT seeded customer email
  // Wait: login-ip limit is 10/60s and we already consumed 8 login calls above from this IP!
  // So pass pre-fetched JWT via env var if provided, otherwise fall back to login.
  const preToken = __ENV.RL_CHECKOUT_TOKEN || login(API_BASE, email, CUSTOMER_PASSWORD);
  check({ hasToken: !!preToken }, { 'got checkout user token': (x) => x.hasToken });
  if (preToken) {
    let order201 = 0;
    let order429 = 0;
    let orderRetryAfterOk = false;
    for (let i = 0; i < 14; i++) {
      const res = http.post(
        `${API_BASE}/api/v1/orders`,
        JSON.stringify({ items: [{ productId: product.id, quantity: 1 }] }),
        {
          headers: {
            'Content-Type': 'application/json',
            Authorization: `Bearer ${preToken}`,
            'Idempotency-Key': `rl-order-${Date.now()}-${i}`,
          },
          tags: { endpoint: 'rl_order' },
          responseCallback: http.expectedStatuses(201, 429),
        }
      );
      if (res.status === 201) {
        order201++;
      } else if (res.status === 429) {
        order429++;
        const ra = Number(res.headers['Retry-After'] || res.headers['retry-after'] || '0');
        if (ra >= 1) orderRetryAfterOk = true;
      }
    }
    check({ order201, order429, orderRetryAfterOk }, {
      'order rate limit accepted <= 10': (x) => x.order201 > 0 && x.order201 <= 10,
      'order rate limit returned 429': (x) => x.order429 >= 1,
      'order 429 included Retry-After >= 1': (x) => x.orderRetryAfterOk,
    });
  }
}

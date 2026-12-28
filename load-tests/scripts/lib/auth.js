import encoding from 'k6/encoding';
import http from 'k6/http';

const tokenCache = {};

function decodeJwtExp(token) {
  try {
    const parts = token.split('.');
    if (parts.length !== 3) return 0;
    const payloadStr = encoding.b64decode(parts[1], 'rawurl', 's');
    const payload = JSON.parse(payloadStr);
    return typeof payload.exp === 'number' ? payload.exp : 0;
  } catch (_) {
    return 0;
  }
}

export function login(apiBase, email, password) {
  const res = http.post(
    `${apiBase}/api/v1/auth/login`,
    JSON.stringify({ email, password }),
    {
      headers: { 'Content-Type': 'application/json' },
      tags: { endpoint: 'auth_login' },
    }
  );
  if (res.status !== 200) {
    return null;
  }
  const body = res.json();
  if (!body || !body.accessToken) {
    return null;
  }
  const exp = decodeJwtExp(body.accessToken);
  tokenCache[email] = { token: body.accessToken, exp };
  return body.accessToken;
}

export function getToken(apiBase, email, password, refreshBufferSeconds = 60) {
  const nowSec = Math.floor(Date.now() / 1000);
  const cached = tokenCache[email];
  if (cached && cached.exp - nowSec > refreshBufferSeconds) {
    return cached.token;
  }
  return login(apiBase, email, password);
}

export function invalidateToken(email) {
  delete tokenCache[email];
}

export function requestWithAuthRetry(fn, apiBase, email, password) {
  let token = getToken(apiBase, email, password);
  if (!token) {
    return { status: 0, body: '', json: () => null };
  }
  let res = fn(token);
  if (res.status === 401) {
    invalidateToken(email);
    token = getToken(apiBase, email, password);
    if (token) {
      res = fn(token);
    }
  }
  return res;
}

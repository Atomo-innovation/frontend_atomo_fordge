/**
 * Vision API client — supports multiple backends (board + local).
 *
 * Use:
 * - board (person detection): VISION_API_URL
 * - local PC (face debug):    VISION_FACE_API_URL
 */

function resolveDefaultBase() {
  return (
    process.env.VISION_API_URL
    || process.env.BACKEND_API_URL
    || `http://${process.env.BOARD_IP || '192.168.1.20'}:3000`
  ).replace(/\/$/, '');
}

function isPlainJsonBody(body) {
  if (!body || typeof body !== 'object') return false;
  if (Buffer.isBuffer(body)) return false;
  if (typeof FormData !== 'undefined' && body instanceof FormData) return false;
  if (typeof Blob !== 'undefined' && body instanceof Blob) return false;
  if (typeof URLSearchParams !== 'undefined' && body instanceof URLSearchParams) return false;
  if (typeof body.pipe === 'function') return false;
  return true;
}

function buildRequestBody(body) {
  if (!body) return undefined;
  return isPlainJsonBody(body) ? JSON.stringify(body) : body;
}

function buildAuthHeaders(token, body, extraHeaders = {}) {
  const headers = { Authorization: `Bearer ${token}`, ...extraHeaders };
  if (isPlainJsonBody(body) && !headers['Content-Type']) {
    headers['Content-Type'] = 'application/json';
  }
  return headers;
}

function createVisionClient(baseUrl, { label = 'vision' } = {}) {
  const BASE = String(baseUrl || resolveDefaultBase()).replace(/\/$/, '');
  let cachedToken = process.env.BACKEND_API_TOKEN || null;
  let tokenExpiresAt = 0;

  async function loginForToken() {
    const res = await fetch(`${BASE}/api/auth/login`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        username: process.env.BACKEND_API_USER || 'admin',
        password: process.env.BACKEND_API_PASSWORD || 'admin123',
      }),
    });
    if (!res.ok) throw new Error(`[${label}] login failed (${res.status})`);
    const data = await res.json();
    if (!data.token) throw new Error(`[${label}] login did not return a token`);
    cachedToken = data.token;
    tokenExpiresAt = Date.now() + 23 * 60 * 60 * 1000;
    return cachedToken;
  }

  async function getToken() {
    if (process.env.BACKEND_API_TOKEN) return process.env.BACKEND_API_TOKEN;
    if (cachedToken && Date.now() < tokenExpiresAt) return cachedToken;
    return loginForToken();
  }

  async function apiFetch(path, options = {}) {
    const url = path.startsWith('http') ? path : `${BASE}${path.startsWith('/') ? path : `/${path}`}`;
    const token = await getToken();

    if (process.env.VISION_DEBUG === '1') {
      console.log(`[${label}] -> ${options.method || 'GET'} ${url}`);
    }

    const res = await fetch(url, {
      ...options,
      headers: buildAuthHeaders(token, options.body, options.headers || {}),
      body: buildRequestBody(options.body),
    });

    if (process.env.VISION_DEBUG === '1') {
      console.log(`[${label}] <- ${res.status} ${url}`);
    }

    if (res.status === 401 && !process.env.BACKEND_API_TOKEN) {
      cachedToken = null;
      tokenExpiresAt = 0;
      const retryToken = await loginForToken();
      return fetch(url, {
        ...options,
        headers: buildAuthHeaders(retryToken, options.body, options.headers || {}),
        body: buildRequestBody(options.body),
      });
    }

    return res;
  }

  async function apiJson(path, options = {}) {
    const res = await apiFetch(path, options);
    const text = await res.text();
    let data = null;
    if (text) {
      try {
        data = JSON.parse(text);
      } catch {
        data = { raw: text };
      }
    }
    if (!res.ok) {
      const msg = data?.error || data?.message || `Vision API error (${res.status})`;
      const err = new Error(msg);
      err.status = res.status;
      err.data = data;
      throw err;
    }
    return data;
  }

  async function isReachable() {
    try {
      const res = await fetch(`${BASE}/health`, { signal: AbortSignal.timeout(2500) });
      return res.ok;
    } catch {
      return false;
    }
  }

  return { BASE, apiFetch, apiJson, isReachable };
}

const defaultClient = createVisionClient(resolveDefaultBase(), { label: 'board' });

module.exports = {
  // Default board client (backwards compatible)
  BASE: defaultClient.BASE,
  apiFetch: defaultClient.apiFetch,
  apiJson: defaultClient.apiJson,
  isReachable: defaultClient.isReachable,
  // Multi-client support
  createVisionClient,
};

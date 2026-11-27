(() => {
  'use strict';

  const TOKEN_KEY = 'gotrade_token';
  const DEFAULT_MOCK_URL = 'http://127.0.0.1:8089';

  function getToken() {
    try {
      return window.localStorage.getItem(TOKEN_KEY) || '';
    } catch (_) {
      return '';
    }
  }

  function setToken(token) {
    try {
      if (token) {
        window.localStorage.setItem(TOKEN_KEY, String(token));
      } else {
        window.localStorage.removeItem(TOKEN_KEY);
      }
    } catch (_) {
      // Ignore storage errors in restricted contexts.
    }
  }

  function clearToken() {
    setToken('');
  }

  function parseTokenClaims(token) {
    const raw = token || getToken();
    if (!raw) return null;
    const parts = raw.split('.');
    if (parts.length < 2) return null;
    try {
      const base64 = parts[1].replace(/-/g, '+').replace(/_/g, '/');
      const padded = base64 + '='.repeat((4 - (base64.length % 4)) % 4);
      const binary = window.atob(padded);
      const bytes = Uint8Array.from(binary, (ch) => ch.charCodeAt(0));
      const text = new TextDecoder().decode(bytes);
      return JSON.parse(text);
    } catch (_) {
      return null;
    }
  }

  function normalizeBaseUrl(baseUrl) {
    const cleaned = String(baseUrl || DEFAULT_MOCK_URL).trim();
    return (cleaned || DEFAULT_MOCK_URL).replace(/\/+$/, '');
  }

  const api = {
    TOKEN_KEY,
    onLog: null,

    getToken,
    setToken,
    clearToken,
    parseTokenClaims,

    async request(method, url, options = {}) {
      const { body, headers = {}, auth = true } = options;
      const reqHeaders = Object.assign({ Accept: 'application/json' }, headers);

      if (auth) {
        const token = getToken();
        if (token && !reqHeaders.Authorization) {
          reqHeaders.Authorization = `Bearer ${token}`;
        }
      }

      const fetchOpts = {
        method: String(method || 'GET').toUpperCase(),
        headers: reqHeaders,
      };

      if (body !== undefined) {
        if (!reqHeaders['Content-Type'] && !reqHeaders['content-type']) {
          reqHeaders['Content-Type'] = 'application/json';
        }
        fetchOpts.body = typeof body === 'string' ? body : JSON.stringify(body);
      }

      const started = performance.now();
      let status = 0;
      let ok = false;
      let json = null;
      let rawText = '';

      try {
        const resp = await window.fetch(url, fetchOpts);
        status = resp.status;
        ok = resp.ok;
        rawText = await resp.text();
        if (rawText) {
          try {
            json = JSON.parse(rawText);
          } catch (_) {
            json = { raw: rawText };
          }
        }
      } catch (err) {
        const elapsedMs = Math.max(0, Math.round(performance.now() - started));
        const errPayload = {
          code: 'NETWORK_ERROR',
          message: err && err.message ? err.message : 'Network request failed',
        };
        if (typeof api.onLog === 'function') {
          api.onLog({
            method: fetchOpts.method,
            url,
            status: 0,
            ok: false,
            elapsedMs,
            json: errPayload,
          });
        }
        return {
          ok: false,
          status: 0,
          elapsedMs,
          json: errPayload,
          data: null,
          code: errPayload.code,
          message: errPayload.message,
        };
      }

      const elapsedMs = Math.max(0, Math.round(performance.now() - started));
      if (typeof api.onLog === 'function') {
        api.onLog({
          method: fetchOpts.method,
          url,
          status,
          ok,
          elapsedMs,
          json,
        });
      }

      const hasEnvelopeData = json && typeof json === 'object' && Object.prototype.hasOwnProperty.call(json, 'data');
      return {
        ok,
        status,
        elapsedMs,
        json,
        data: hasEnvelopeData ? json.data : json,
        code: json && typeof json === 'object' ? json.code || '' : '',
        message: json && typeof json === 'object' ? json.message || json.error || '' : rawText,
      };
    },

    healthz() {
      return api.request('GET', '/healthz', { auth: false });
    },

    register(username, password) {
      return api.request('POST', '/api/v1/auth/register', {
        auth: false,
        body: { username, password },
      });
    },

    async login(username, password) {
      const res = await api.request('POST', '/api/v1/auth/login', {
        auth: false,
        body: { username, password },
      });
      if (res.ok && res.data && res.data.token) {
        setToken(res.data.token);
      }
      return res;
    },

    async createMerchant(name, webhookUrl, webhookSecret) {
      const res = await api.request('POST', '/api/v1/merchants', {
        body: {
          name,
          webhookUrl: webhookUrl || '',
          webhookSecret: webhookSecret || '',
        },
      });
      if (res.ok && res.data && res.data.token) {
        setToken(res.data.token);
      }
      return res;
    },

    updateWebhook(webhookUrl, webhookSecret) {
      return api.request('PATCH', '/api/v1/merchant/webhook', {
        body: {
          webhookUrl: webhookUrl || '',
          webhookSecret: webhookSecret || '',
        },
      });
    },

    listDeliveries(limit = 30) {
      const n = Number(limit) > 0 ? Number(limit) : 30;
      return api.request('GET', `/api/v1/merchant/webhook-deliveries?limit=${encodeURIComponent(n)}`);
    },

    listSKUs(limit = 50) {
      const n = Number(limit) > 0 ? Number(limit) : 50;
      return api.request('GET', `/api/v1/skus?limit=${encodeURIComponent(n)}`, { auth: false });
    },

    getSKUDetail(id) {
      return api.request('GET', `/api/v1/skus/${encodeURIComponent(id)}`, { auth: false });
    },

    createSKU(payload) {
      return api.request('POST', '/api/v1/merchant/skus', { body: payload });
    },

    updateSKU(id, payload) {
      return api.request('PATCH', `/api/v1/merchant/skus/${encodeURIComponent(id)}`, { body: payload });
    },

    adjustStock(id, delta) {
      return api.request('POST', `/api/v1/merchant/skus/${encodeURIComponent(id)}/stock-adjustments`, {
        body: { delta: Number(delta) },
      });
    },

    createOrder(skuId, quantity, expectedUnitPriceFen, idemKey) {
      const headers = {};
      if (idemKey) {
        headers['Idempotency-Key'] = String(idemKey);
      }
      return api.request('POST', '/api/v1/orders', {
        headers,
        body: {
          skuId: Number(skuId),
          quantity: Number(quantity),
          expectedUnitPriceFen: Number(expectedUnitPriceFen),
        },
      });
    },

    listOrders(limit = 30) {
      const n = Number(limit) > 0 ? Number(limit) : 30;
      return api.request('GET', `/api/v1/orders?limit=${encodeURIComponent(n)}`);
    },

    getOrder(id) {
      return api.request('GET', `/api/v1/orders/${encodeURIComponent(id)}`);
    },

    cancelOrder(id) {
      return api.request('POST', `/api/v1/orders/${encodeURIComponent(id)}/cancel`);
    },

    createPayment(orderId) {
      return api.request('POST', `/api/v1/orders/${encodeURIComponent(orderId)}/payments`);
    },

    getPayment(orderId) {
      return api.request('GET', `/api/v1/orders/${encodeURIComponent(orderId)}/payment`);
    },

    getRefund(orderId) {
      return api.request('GET', `/api/v1/orders/${encodeURIComponent(orderId)}/refund`);
    },

    demoCompletePayment(paymentNo, succeed = true) {
      return api.request('POST', `/api/v1/demo/payments/${encodeURIComponent(paymentNo)}/complete`, {
        body: { succeed: Boolean(succeed) },
      });
    },

    mockApplyFault(baseUrl, payload) {
      const url = `${normalizeBaseUrl(baseUrl)}/admin/fault`;
      return api.request('POST', url, { auth: false, body: payload || {} });
    },

    mockStats(baseUrl) {
      const url = `${normalizeBaseUrl(baseUrl)}/admin/stats`;
      return api.request('GET', url, { auth: false });
    },
  };

  window.GoTradeAPI = api;
})();

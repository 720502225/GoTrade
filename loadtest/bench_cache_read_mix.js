import http from 'k6/http';
import { check } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const BASE_URL = (__ENV.BASE_URL || 'http://127.0.0.1:8080').replace(/\/+$/, '');
const BUYER_TOKEN = __ENV.BUYER_TOKEN || '';
const SKU_ID = Number(__ENV.SKU_ID || 1);
const SKU_PRICE_FEN = Number(__ENV.SKU_PRICE_FEN || 1000);
const RUN_ID = Math.random().toString(36).slice(2, 10);

const skuDetailMs = new Trend('sku_detail_ms', true);
const orderCreateMs = new Trend('order_create_ms', true);
const cacheHits = new Counter('cache_hits');
const cacheMisses = new Counter('cache_misses');

export const options = {
  vus: Number(__ENV.VUS || 80),
  duration: __ENV.DURATION || '15s',
};

function parseJSON(res) {
  try {
    return res.json();
  } catch (_) {
    return null;
  }
}

export default function () {
  if (Math.random() < 0.9) {
    const res = http.get(`${BASE_URL}/api/v1/skus/${SKU_ID}`, {
      tags: { name: 'GET /api/v1/skus/:id' },
    });
    skuDetailMs.add(res.timings.duration);
    const body = parseJSON(res);
    const ok = check(res, { 'sku detail 200': (r) => r.status === 200 });
    if (ok && body && body.data) {
      if (body.data.cacheHit === true) {
        cacheHits.add(1);
        cacheMisses.add(0);
      } else {
        cacheHits.add(0);
        cacheMisses.add(1);
      }
    }
    return;
  }

  const payload = JSON.stringify({
    skuId: SKU_ID,
    quantity: 1,
    expectedUnitPriceFen: SKU_PRICE_FEN,
  });
  const res = http.post(`${BASE_URL}/api/v1/orders`, payload, {
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${BUYER_TOKEN}`,
      'Idempotency-Key': `mix-${RUN_ID}-${__VU}-${__ITER}`,
    },
    tags: { name: 'POST /api/v1/orders' },
  });
  orderCreateMs.add(res.timings.duration);
  check(res, { 'order created': (r) => r.status === 201 || r.status === 200 });
}

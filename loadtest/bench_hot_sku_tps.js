import http from 'k6/http';
import { check } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const BASE_URL = (__ENV.BASE_URL || 'http://127.0.0.1:8080').replace(/\/+$/, '');
const TOKENS = (__ENV.BUYER_TOKENS || __ENV.BUYER_TOKEN || '')
  .split(',')
  .map((t) => t.trim())
  .filter(Boolean);
const SKU_ID = Number(__ENV.SKU_ID || 1);
const SKU_PRICE_FEN = Number(__ENV.SKU_PRICE_FEN || 1000);
const RUN_ID = Math.random().toString(36).slice(2, 10);

const hotOrderMs = new Trend('hot_order_ms', true);
const ordersCreated = new Counter('orders_created');

export const options = {
  vus: Number(__ENV.VUS || 60),
  duration: __ENV.DURATION || '15s',
};

export default function () {
  if (TOKENS.length === 0) {
    throw new Error('BUYER_TOKENS env var is required');
  }
  const token = TOKENS[__VU % TOKENS.length];
  const payload = JSON.stringify({
    skuId: SKU_ID,
    quantity: 1,
    expectedUnitPriceFen: SKU_PRICE_FEN,
  });

  const res = http.post(`${BASE_URL}/api/v1/orders`, payload, {
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${token}`,
      'Idempotency-Key': `hot-${RUN_ID}-${__VU}-${__ITER}`,
    },
    tags: { name: 'POST /api/v1/orders' },
  });

  hotOrderMs.add(res.timings.duration);
  const ok = check(res, { 'order created': (r) => r.status === 201 || r.status === 200 });
  ordersCreated.add(ok ? 1 : 0);
}

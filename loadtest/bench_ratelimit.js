import http from 'k6/http';
import { check } from 'k6';
import { Counter, Rate } from 'k6/metrics';

const BASE_URL = (__ENV.BASE_URL || 'http://127.0.0.1:8080').replace(/\/+$/, '');
const BUYER_TOKEN = __ENV.BUYER_TOKEN || '';
const SKU_ID = Number(__ENV.SKU_ID || 1);
const SKU_PRICE_FEN = Number(__ENV.SKU_PRICE_FEN || 1000);
const RUN_ID = Math.random().toString(36).slice(2, 10);

const allowedOrders = new Counter('allowed_orders');
const rateLimited429 = new Counter('rate_limited_429');
const otherErrors = new Counter('other_errors');
const rateLimitedRatio = new Rate('rate_limited_ratio');

const expectedStatus = http.expectedStatuses(200, 201, 429);

export const options = {
  vus: Number(__ENV.VUS || 40),
  duration: __ENV.DURATION || '10s',
};

export default function () {
  const payload = JSON.stringify({
    skuId: SKU_ID,
    quantity: 1,
    expectedUnitPriceFen: SKU_PRICE_FEN,
  });

  const res = http.post(`${BASE_URL}/api/v1/orders`, payload, {
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${BUYER_TOKEN}`,
      'Idempotency-Key': `rl-${RUN_ID}-${__VU}-${__ITER}`,
    },
    responseCallback: expectedStatus,
    tags: { name: 'POST /api/v1/orders' },
  });

  if (res.status === 200 || res.status === 201) {
    allowedOrders.add(1);
    rateLimited429.add(0);
    otherErrors.add(0);
    rateLimitedRatio.add(false);
  } else if (res.status === 429) {
    allowedOrders.add(0);
    rateLimited429.add(1);
    otherErrors.add(0);
    rateLimitedRatio.add(true);
  } else {
    allowedOrders.add(0);
    rateLimited429.add(0);
    otherErrors.add(1);
    rateLimitedRatio.add(false);
  }

  check(res, { 'allowed or rate limited': (r) => r.status === 200 || r.status === 201 || r.status === 429 });
}

import http from 'k6/http';
import { check } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const BASE_URL = (__ENV.BASE_URL || 'http://127.0.0.1:8080').replace(/\/+$/, '');
const BUYER_TOKEN = __ENV.BUYER_TOKEN || '';
const SKU_ID = Number(__ENV.SKU_ID || 1);
const B_SKU_IDS = (__ENV.B_SKU_IDS || '')
  .split(',')
  .map((s) => Number(s.trim()))
  .filter((n) => Number.isFinite(n) && n > 0);
const SKU_POOL = B_SKU_IDS.length > 0 ? B_SKU_IDS : [SKU_ID];
const SKU_PRICE_FEN = Number(__ENV.SKU_PRICE_FEN || 1000);
const RUN_ID = Math.random().toString(36).slice(2, 10);

const paymentCallbackMs = new Trend('payment_callback_ms', true);
const paymentCallbackOk = new Counter('payment_callback_ok');

export const options = {
  vus: Number(__ENV.VUS || 20),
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
  const authHeaders = {
    'Content-Type': 'application/json',
    Authorization: `Bearer ${BUYER_TOKEN}`,
  };

  const targetSkuId = SKU_POOL[(__VU - 1) % SKU_POOL.length];
  const orderRes = http.post(
    `${BASE_URL}/api/v1/orders`,
    JSON.stringify({ skuId: targetSkuId, quantity: 1, expectedUnitPriceFen: SKU_PRICE_FEN }),
    {
      headers: Object.assign({ 'Idempotency-Key': `wh-${RUN_ID}-${__VU}-${__ITER}` }, authHeaders),
      tags: { name: 'POST /api/v1/orders' },
    }
  );
  const orderBody = parseJSON(orderRes);
  const orderId = orderBody && orderBody.data && (orderBody.data.id || (orderBody.data.order && orderBody.data.order.id));
  if (!check(orderRes, { 'order created': (r) => (r.status === 201 || r.status === 200) && Boolean(orderId) })) {
    return;
  }

  const payRes = http.post(`${BASE_URL}/api/v1/orders/${orderId}/payments`, null, {
    headers: authHeaders,
    tags: { name: 'POST /api/v1/orders/:id/payments' },
  });
  const payBody = parseJSON(payRes);
  const paymentNo = payBody && payBody.data && payBody.data.paymentNo;
  if (!check(payRes, { 'payment created': (r) => (r.status === 201 || r.status === 200) && Boolean(paymentNo) })) {
    return;
  }

  const completeRes = http.post(
    `${BASE_URL}/api/v1/demo/payments/${paymentNo}/complete`,
    JSON.stringify({ succeed: true }),
    {
      headers: authHeaders,
      tags: { name: 'POST /api/v1/demo/payments/:paymentNo/complete' },
    }
  );
  paymentCallbackMs.add(completeRes.timings.duration);
  const ok = check(completeRes, { 'payment callback 200': (r) => r.status === 200 });
  paymentCallbackOk.add(ok ? 1 : 0);
}

(() => {
  'use strict';

  const API = window.GoTradeAPI;
  const MAX_LOG_ENTRIES = 60;

  const state = {
    selectedSkuId: '',
    selectedOrderId: '',
    ordersById: new Map(),
    paymentByOrderId: new Map(),
    refundByOrderId: new Map(),
    lastCallbackByOrderId: new Map(),
  };

  function $(id) {
    return document.getElementById(id);
  }

  function $$(selector) {
    return Array.from(document.querySelectorAll(selector));
  }

  function escapeHTML(value) {
    return String(value == null ? '' : value)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  function formatFen(fen) {
    const num = Number(fen);
    if (!Number.isFinite(num)) return '-';
    return `¥${(num / 100).toFixed(2)} (${num}分)`;
  }

  function formatTime(iso) {
    if (!iso) return '-';
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return String(iso);
    return d.toLocaleString('zh-CN', { hour12: false });
  }

  function newIdemKey(prefix = 'idem') {
    const rand = Math.random().toString(36).slice(2, 10);
    return `${prefix}-${Date.now()}-${rand}`;
  }

  function statusBadgeClass(status) {
    const s = String(status || '').toUpperCase();
    if (['OK', 'ON_SALE', 'PAID', 'SUCCEEDED', 'ACTIVE'].includes(s)) return 'badge-ok';
    if (['PENDING', 'PENDING_PAYMENT', 'INIT', 'PAYING', 'RETRYING', 'DRAFT', 'FLASH', 'DEGRADED'].includes(s)) {
      return 'badge-warn';
    }
    if (['CANCELED', 'FAILED', 'DEAD', 'OFF_SALE', 'CLOSED', 'DOWN', 'UNHEALTHY'].includes(s)) {
      return 'badge-err';
    }
    return 'badge-info';
  }

  function truncateJSON(obj, maxLen = 700) {
    if (obj === null || obj === undefined) return '';
    let text = '';
    try {
      text = JSON.stringify(obj, null, 2);
    } catch (_) {
      text = String(obj);
    }
    if (text.length > maxLen) {
      return `${text.slice(0, maxLen)}\n... (已截断，共 ${text.length} 字符)`;
    }
    return text;
  }

  function appendLogEntry({ level, statusLabel, method, url, elapsedMs, body }) {
    const box = $('api-log');
    if (!box) return;
    const empty = box.querySelector('.log-empty');
    if (empty) empty.remove();

    const now = new Date().toLocaleTimeString('zh-CN', { hour12: false });
    const entry = document.createElement('div');
    entry.className = `log-entry ${level}`;

    const badgeCls = level === 'log-ok' ? 'status-2xx' : level === 'log-warn' ? 'status-4xx' : 'status-5xx';
    const msText = elapsedMs !== undefined && elapsedMs !== null ? ` · ${elapsedMs}ms` : '';
    const preHtml = body ? `<pre>${escapeHTML(body)}</pre>` : '';

    entry.innerHTML =
      `<div>` +
      `<span class="badge ${badgeCls}">${escapeHTML(statusLabel)}</span> ` +
      `<strong>${escapeHTML(method)}</strong> ` +
      `<span>${escapeHTML(url)}</span>` +
      `<span style="color:#94a3b8"> [${escapeHTML(now)}${escapeHTML(msText)}]</span>` +
      `</div>${preHtml}`;

    box.insertBefore(entry, box.firstChild);
    while (box.children.length > MAX_LOG_ENTRIES) {
      box.removeChild(box.lastChild);
    }
  }

  function logNotice(level, title, detail) {
    appendLogEntry({
      level: level || 'log-ok',
      statusLabel: level === 'log-err' ? 'WARN' : level === 'log-warn' ? 'NOTICE' : 'INFO',
      method: 'UI',
      url: title,
      elapsedMs: null,
      body: typeof detail === 'string' ? detail : detail ? truncateJSON(detail, 500) : '',
    });
  }

  function clearLog() {
    const box = $('api-log');
    if (!box) return;
    box.innerHTML = '<div class="log-empty">暂无请求记录，执行上方操作即可在此查看状态码与返回 JSON。</div>';
  }

  if (API) {
    API.onLog = ({ method, url, status, elapsedMs, json }) => {
      let level = 'log-err';
      if (status >= 200 && status < 300) level = 'log-ok';
      else if (status >= 400 && status < 500) level = 'log-warn';
      const statusLabel = status > 0 ? `HTTP ${status}` : 'NET ERR';
      appendLogEntry({
        level,
        statusLabel,
        method,
        url,
        elapsedMs,
        body: truncateJSON(json, 650),
      });
    };
  }

  function renderHealth(res) {
    const container = $('health-badges');
    if (!container) return;
    if (!res || (!res.json && !res.ok)) {
      container.innerHTML = '<span class="badge badge-err">API 不可达</span>';
      return;
    }
    const components = (res.json && res.json.components) || {};
    const names = [
      ['mysql', 'MySQL'],
      ['redis', 'Redis'],
      ['kafka', 'Kafka'],
    ];
    const items = names.map(([key, label]) => {
      const raw = String(components[key] || 'unknown');
      const isOk = raw.toLowerCase() === 'ok';
      const cls = isOk ? 'badge-ok' : key === 'mysql' ? 'badge-err' : 'badge-warn';
      return `<span class="badge ${cls}">${escapeHTML(label)}: ${escapeHTML(raw)}</span>`;
    });
    const overall = (res.json && res.json.status) || (res.ok ? 'ok' : 'unhealthy');
    items.unshift(`<span class="badge ${statusBadgeClass(overall)}">总体: ${escapeHTML(overall)}</span>`);
    container.innerHTML = items.join('');
  }

  async function loadHealthz() {
    const res = await API.healthz();
    renderHealth(res);
  }

  function updateAuthUI() {
    const pill = $('auth-status');
    if (!pill) return;
    const token = API.getToken();
    if (!token) {
      pill.textContent = '未登录';
      pill.className = 'auth-pill';
      return;
    }
    const claims = API.parseTokenClaims(token);
    if (claims && (claims.username || claims.role)) {
      const uname = claims.username || `uid:${claims.userId || '?'}`;
      const role = claims.role || 'USER';
      pill.textContent = `${uname} · ${role}`;
      pill.className = 'auth-pill badge-ok';
    } else {
      pill.textContent = '已登录 (JWT)';
      pill.className = 'auth-pill badge-info';
    }
  }

  async function handleRegister() {
    const username = ($('auth-username')?.value || '').trim();
    const password = $('auth-password')?.value || '';
    if (!username || !password) {
      logNotice('log-warn', '请填写用户名与密码（密码至少 6 位）');
      return;
    }
    const res = await API.register(username, password);
    if (res.ok) {
      logNotice('log-ok', `用户 ${username} 注册成功，可点击「登录」获取 JWT`);
    }
  }

  async function handleLogin() {
    const username = ($('auth-username')?.value || '').trim();
    const password = $('auth-password')?.value || '';
    if (!username || !password) {
      logNotice('log-warn', '请填写用户名与密码');
      return;
    }
    const res = await API.login(username, password);
    if (res.ok) {
      updateAuthUI();
      loadOrders();
    }
  }

  function handleLogout() {
    API.clearToken();
    state.ordersById.clear();
    state.paymentByOrderId.clear();
    state.refundByOrderId.clear();
    state.lastCallbackByOrderId.clear();
    state.selectedOrderId = '';
    updateAuthUI();
    const orderList = $('order-list');
    if (orderList) orderList.innerHTML = '<p class="empty-tip">已退出登录，请重新登录后查看订单。</p>';
    const orderDetail = $('order-detail-box');
    if (orderDetail) orderDetail.innerHTML = '<p class="empty-tip">请先登录并选择订单。</p>';
    logNotice('log-ok', '已清除本地 JWT Token');
  }

  function switchTab(tabName) {
    $$('.tab-btn[data-tab]').forEach((btn) => {
      btn.classList.toggle('active', btn.dataset.tab === tabName);
    });
    $$('.tab-panel').forEach((panel) => {
      panel.classList.toggle('active', panel.id === `tab-${tabName}`);
    });
    if (tabName === 'orders' && API.getToken()) {
      loadOrders();
    } else if (tabName === 'merchant' && API.getToken()) {
      const claims = API.parseTokenClaims();
      if (claims && claims.role === 'MERCHANT') {
        loadDeliveries();
      }
    } else if (tabName === 'webhook') {
      handleRefreshMockStats();
    }
  }

  function renderSKUList(skus) {
    const box = $('sku-list');
    if (!box) return;
    if (!Array.isArray(skus) || skus.length === 0) {
      box.innerHTML = '<p class="empty-tip">暂无在售商品，请先在「商家工作台」创建并上架 ON_SALE 商品。</p>';
      return;
    }
    box.innerHTML = skus
      .map((sku) => {
        const isSelected = String(sku.id) === String(state.selectedSkuId);
        const modeCls = sku.saleMode === 'FLASH' ? 'badge-warn' : 'badge-info';
        const windowHtml =
          sku.saleStartAt || sku.saleEndAt
            ? `<div class="card-sub">抢购窗口：${escapeHTML(formatTime(sku.saleStartAt))} ~ ${escapeHTML(formatTime(sku.saleEndAt))}</div>`
            : '';
        return (
          `<div class="sku-card" data-sku-id="${escapeHTML(sku.id)}" data-sku-price="${escapeHTML(sku.priceFen)}" ` +
          `style="cursor:pointer;${isSelected ? 'border-color:#2563eb;background:#eff6ff;' : ''}">` +
          `<div class="card-header" style="margin-bottom:6px;padding-bottom:6px;">` +
          `<div><strong>#${escapeHTML(sku.id)} ${escapeHTML(sku.title)}</strong>${windowHtml}</div>` +
          `<div class="actions">` +
          `<span class="badge ${modeCls}">${escapeHTML(sku.saleMode || 'NORMAL')}</span>` +
          `<span class="badge ${statusBadgeClass(sku.status)}">${escapeHTML(sku.status)}</span>` +
          `</div></div>` +
          `<div class="actions" style="justify-content:space-between;">` +
          `<span>单价：<code>${escapeHTML(formatFen(sku.priceFen))}</code> · 版本 v${escapeHTML(sku.version)}</span>` +
          `<button type="button" class="btn btn-sm btn-outline" data-action="select-sku" data-sku-id="${escapeHTML(sku.id)}" data-sku-price="${escapeHTML(sku.priceFen)}">选中并查详情</button>` +
          `</div></div>`
        );
      })
      .join('');
  }

  async function loadSKUs() {
    const res = await API.listSKUs(50);
    if (!res.ok) {
      const box = $('sku-list');
      if (box) box.innerHTML = `<p class="empty-tip">加载商品失败：${escapeHTML(res.message || res.code || res.status)}</p>`;
      return;
    }
    renderSKUList(Array.isArray(res.data) ? res.data : []);
  }

  function renderSKUDetail(detail) {
    const box = $('sku-detail-box');
    if (!box) return;
    if (!detail || !detail.sku) {
      box.innerHTML = '<p class="empty-tip">暂无商品详情数据。</p>';
      return;
    }
    const { sku, inventory = {}, cacheHit } = detail;
    const hitBadge = cacheHit
      ? '<span class="badge badge-hit">cacheHit: true · Redis 缓存命中</span>'
      : '<span class="badge badge-miss">cacheHit: false · 回源 MySQL</span>';

    box.innerHTML =
      `<div class="actions" style="margin-bottom:10px;">` +
      `<strong>#${escapeHTML(sku.id)} ${escapeHTML(sku.title)}</strong>` +
      `${hitBadge}` +
      `<span class="badge ${statusBadgeClass(sku.status)}">${escapeHTML(sku.status)}</span>` +
      `<span class="badge ${sku.saleMode === 'FLASH' ? 'badge-warn' : 'badge-info'}">${escapeHTML(sku.saleMode)}</span>` +
      `</div>` +
      `<div class="kv-grid">` +
      `<div class="kv-item"><span class="label">当前单价</span><span class="value">${escapeHTML(formatFen(sku.priceFen))}</span></div>` +
      `<div class="kv-item"><span class="label">总库存 totalStock</span><span class="value">${escapeHTML(inventory.totalStock)}</span></div>` +
      `<div class="kv-item"><span class="label">可售 available</span><span class="value">${escapeHTML(inventory.available)}</span></div>` +
      `<div class="kv-item"><span class="label">预占 reserved</span><span class="value">${escapeHTML(inventory.reserved)}</span></div>` +
      `<div class="kv-item"><span class="label">已售 sold</span><span class="value">${escapeHTML(inventory.sold)}</span></div>` +
      `<div class="kv-item"><span class="label">版本号 version</span><span class="value">v${escapeHTML(sku.version)}</span></div>` +
      `</div>` +
      `<div class="card-sub">抢购起止：${escapeHTML(formatTime(sku.saleStartAt))} ~ ${escapeHTML(formatTime(sku.saleEndAt))} · 库存更新时间：${escapeHTML(formatTime(inventory.updatedAt))}</div>`;
  }

  async function loadSKUDetail(skuId) {
    const id = String(skuId || state.selectedSkuId || $('order-sku-id')?.value || '').trim();
    if (!id) {
      logNotice('log-warn', '请先选择或输入 SKU ID 再查询详情');
      return;
    }
    state.selectedSkuId = id;
    const res = await API.getSKUDetail(id);
    if (!res.ok) {
      const box = $('sku-detail-box');
      if (box) box.innerHTML = `<p class="empty-tip">查详情失败（HTTP ${escapeHTML(res.status)}）：${escapeHTML(res.message || res.code)}</p>`;
      return;
    }
    renderSKUDetail(res.data);
  }

  function selectSKU(skuId, priceFen) {
    state.selectedSkuId = String(skuId);
    if ($('order-sku-id')) $('order-sku-id').value = String(skuId);
    if ($('order-expected-price') && priceFen !== undefined && priceFen !== '') {
      $('order-expected-price').value = String(priceFen);
    }
    if ($('order-idem-key') && !$('order-idem-key').value.trim()) {
      $('order-idem-key').value = newIdemKey('order');
    }
    loadSKUDetail(skuId);
  }

  async function handleCreateOrder() {
    const skuId = ($('order-sku-id')?.value || '').trim();
    const qty = Number($('order-qty')?.value || 1);
    const expectedPrice = Number($('order-expected-price')?.value);
    let idemKey = ($('order-idem-key')?.value || '').trim();

    if (!skuId || !Number.isFinite(qty) || qty <= 0 || !Number.isFinite(expectedPrice)) {
      logNotice('log-warn', '请填写完整的 SKU ID、购买数量与期望单价（分）');
      return;
    }
    if (!idemKey) {
      idemKey = newIdemKey('order');
      if ($('order-idem-key')) $('order-idem-key').value = idemKey;
    }

    const res = await API.createOrder(skuId, qty, expectedPrice, idemKey);
    if (res.ok && res.data) {
      state.ordersById.set(String(res.data.id), res.data);
      state.selectedOrderId = String(res.data.id);
      const tag = res.status === 200 ? '幂等重放命中（同单号）' : '下单成功';
      logNotice('log-ok', `${tag}：订单 #${res.data.id} (${res.data.orderNo})，保留幂等键可再次点击验证重放或改参测 409`);
      loadSKUDetail(skuId);
      loadOrders();
    }
  }

  async function handleBurstOrders() {
    const skuId = ($('order-sku-id')?.value || '').trim();
    const qty = Number($('order-qty')?.value || 1);
    const expectedPrice = Number($('order-expected-price')?.value);
    if (!skuId || !Number.isFinite(qty) || qty <= 0 || !Number.isFinite(expectedPrice)) {
      logNotice('log-warn', '连发测限流前请先选中商品或填写 SKU ID 与期望单价');
      return;
    }

    const btn = $('btn-burst-orders');
    if (btn) btn.disabled = true;
    try {
      const batchId = Date.now();
      const tasks = Array.from({ length: 15 }, (_, idx) => {
        const key = `burst-${batchId}-${idx + 1}-${Math.random().toString(36).slice(2, 6)}`;
        return API.createOrder(skuId, qty, expectedPrice, key);
      });
      const results = await Promise.all(tasks);
      const counts = {};
      results.forEach((r) => {
        const k = r.status > 0 ? `HTTP ${r.status}` : 'NET_ERR';
        counts[k] = (counts[k] || 0) + 1;
      });
      const hit429 = counts['HTTP 429'] || 0;
      logNotice(
        hit429 > 0 ? 'log-warn' : 'log-ok',
        `15 并发下单完成（触发 429 限流 ${hit429} 次）`,
        counts
      );
      loadSKUDetail(skuId);
      loadOrders();
    } finally {
      if (btn) btn.disabled = false;
    }
  }

  function renderOrderList(orders) {
    const box = $('order-list');
    if (!box) return;
    if (!Array.isArray(orders) || orders.length === 0) {
      box.innerHTML = '<p class="empty-tip">当前账号暂无订单，可在「买家商城」下单。</p>';
      return;
    }
    box.innerHTML = orders
      .map((ord) => {
        const idStr = String(ord.id);
        const cachedPay = state.paymentByOrderId.get(idStr);
        const isSelected = idStr === String(state.selectedOrderId);
        const lateReady = ord.status === 'CANCELED' && cachedPay && cachedPay.paymentNo;
        const payTag = cachedPay && cachedPay.paymentNo
          ? `<span class="badge badge-info">已记 paymentNo: ${escapeHTML(cachedPay.paymentNo)}</span>`
          : '';
        const cancelTag = ord.cancelReason
          ? `<span class="badge badge-muted">原因: ${escapeHTML(ord.cancelReason)}</span>`
          : '';
        const succeedLabel = lateReady ? '迟到支付成功(测退款)' : '模拟支付成功';
        const succeedCls = lateReady ? 'btn-warning' : 'btn-secondary';

        return (
          `<div class="order-card" data-order-id="${escapeHTML(idStr)}" style="${isSelected ? 'border-color:#2563eb;background:#eff6ff;' : ''}">` +
          `<div class="card-header" style="margin-bottom:6px;padding-bottom:6px;">` +
          `<div><strong>#${escapeHTML(ord.id)} · ${escapeHTML(ord.orderNo)}</strong>` +
          `<div class="card-sub">${escapeHTML(ord.skuTitleSnapshot)} (SKU #${escapeHTML(ord.skuId)}) × ${escapeHTML(ord.quantity)} · 总额 <code>${escapeHTML(formatFen(ord.totalAmountFen))}</code></div>` +
          `</div><div class="actions"><span class="badge ${statusBadgeClass(ord.status)}">${escapeHTML(ord.status)}</span>${cancelTag}</div></div>` +
          `<div class="actions" style="margin-bottom:8px;">${payTag}<span class="card-sub">过期时间：${escapeHTML(formatTime(ord.expiresAt))}</span></div>` +
          `<div class="actions">` +
          `<button type="button" class="btn btn-outline" data-action="detail" data-order-id="${escapeHTML(idStr)}">详情</button>` +
          `<button type="button" class="btn btn-danger-outline" data-action="cancel" data-order-id="${escapeHTML(idStr)}">取消</button>` +
          `<button type="button" class="btn btn-primary" data-action="create-payment" data-order-id="${escapeHTML(idStr)}">拉起支付</button>` +
          `<button type="button" class="btn ${succeedCls}" data-action="pay-succeed" data-order-id="${escapeHTML(idStr)}">${succeedLabel}</button>` +
          `<button type="button" class="btn btn-outline" data-action="pay-fail" data-order-id="${escapeHTML(idStr)}">模拟支付失败</button>` +
          `<button type="button" class="btn btn-outline" data-action="get-payment" data-order-id="${escapeHTML(idStr)}">查支付</button>` +
          `<button type="button" class="btn btn-outline" data-action="get-refund" data-order-id="${escapeHTML(idStr)}">查退款</button>` +
          `</div></div>`
        );
      })
      .join('');
  }

  async function loadOrders() {
    if (!API.getToken()) {
      const box = $('order-list');
      if (box) box.innerHTML = '<p class="empty-tip">请先登录后点击「刷新订单」。</p>';
      return;
    }
    const res = await API.listOrders(30);
    if (!res.ok) {
      const box = $('order-list');
      if (box) box.innerHTML = `<p class="empty-tip">加载订单失败（HTTP ${escapeHTML(res.status)}）：${escapeHTML(res.message || res.code)}</p>`;
      return;
    }
    const list = Array.isArray(res.data) ? res.data : [];
    state.ordersById.clear();
    list.forEach((o) => state.ordersById.set(String(o.id), o));
    renderOrderList(list);
    if (state.selectedOrderId && state.ordersById.has(String(state.selectedOrderId))) {
      renderOrderDetail(state.selectedOrderId);
    }
  }

  function renderOrderDetail(orderId) {
    const box = $('order-detail-box');
    if (!box) return;
    const idStr = String(orderId || '');
    const ord = state.ordersById.get(idStr);
    if (!ord) {
      box.innerHTML = '<p class="empty-tip">未找到该订单，请先点击「刷新订单」。</p>';
      return;
    }

    const pay = state.paymentByOrderId.get(idStr);
    const refund = state.refundByOrderId.get(idStr);
    const lastCb = state.lastCallbackByOrderId.get(idStr);
    const lateReady = ord.status === 'CANCELED' && pay && pay.paymentNo;

    const payHtml = pay
      ? `<div class="item-card" style="margin-top:8px;">` +
        `<div class="actions" style="justify-content:space-between;margin-bottom:4px;">` +
        `<strong>支付单（内存已记住 paymentNo）</strong>` +
        `<span class="badge ${statusBadgeClass(pay.status)}">${escapeHTML(pay.status)}</span></div>` +
        `<div>paymentNo：<code>${escapeHTML(pay.paymentNo)}</code></div>` +
        `<div>金额：${escapeHTML(formatFen(pay.amountFen))} · 网关单号：<code>${escapeHTML(pay.gatewayTradeNo || '-')}</code></div>` +
        `<div class="card-sub">成功时间：${escapeHTML(formatTime(pay.succeededAt))} · 创建时间：${escapeHTML(formatTime(pay.createdAt))}</div>` +
        `</div>`
      : '<p class="card-sub" style="margin-top:8px;">尚未拉起或查询支付单（点击「拉起支付」将把 paymentNo 保存在内存中）。</p>';

    const refundHtml = refund
      ? `<div class="item-card" style="margin-top:8px;border-color:#fde68a;background:#fffbeb;">` +
        `<div class="actions" style="justify-content:space-between;margin-bottom:4px;">` +
        `<strong>退款单（补偿记录）</strong>` +
        `<span class="badge ${statusBadgeClass(refund.status)}">${escapeHTML(refund.status)}</span></div>` +
        `<div>refundNo：<code>${escapeHTML(refund.refundNo)}</code> · 原因：<span class="badge badge-warn">${escapeHTML(refund.reason)}</span></div>` +
        `<div>退款金额：${escapeHTML(formatFen(refund.amountFen))} · 完成时间：${escapeHTML(formatTime(refund.finishedAt))}</div>` +
        `</div>`
      : '';

    const cbHtml = lastCb ? `<pre>${escapeHTML(truncateJSON(lastCb, 500))}</pre>` : '';
    const lateTip = lateReady
      ? `<p class="form-hint" style="margin-top:8px;">当前订单已 <code>CANCELED</code> 且内存仍保留 <code>${escapeHTML(pay.paymentNo)}</code>，点击下方「迟到支付成功」即可演示 <code>LATE_PAYMENT</code> 自动补偿退款！</p>`
      : '';

    box.innerHTML =
      `<div class="actions" style="justify-content:space-between;margin-bottom:8px;">` +
      `<strong>订单 #${escapeHTML(ord.id)} · ${escapeHTML(ord.orderNo)}</strong>` +
      `<span class="badge ${statusBadgeClass(ord.status)}">${escapeHTML(ord.status)}</span></div>` +
      `<div class="kv-grid">` +
      `<div class="kv-item"><span class="label">商品</span><span class="value" style="font-size:13px;">${escapeHTML(ord.skuTitleSnapshot)}</span></div>` +
      `<div class="kv-item"><span class="label">数量 / 单价</span><span class="value" style="font-size:13px;">${escapeHTML(ord.quantity)} × ${escapeHTML(formatFen(ord.unitPriceFen))}</span></div>` +
      `<div class="kv-item"><span class="label">总金额</span><span class="value" style="font-size:13px;">${escapeHTML(formatFen(ord.totalAmountFen))}</span></div>` +
      `<div class="kv-item"><span class="label">幂等键</span><span class="value" style="font-size:12px;">${escapeHTML(ord.idempotencyKey)}</span></div>` +
      `</div>` +
      `<div class="card-sub">创建：${escapeHTML(formatTime(ord.createdAt))} · 过期：${escapeHTML(formatTime(ord.expiresAt))}` +
      `${ord.paidAt ? ` · 支付：${escapeHTML(formatTime(ord.paidAt))}` : ''}` +
      `${ord.cancelReason ? ` · 取消原因：${escapeHTML(ord.cancelReason)}` : ''}</div>` +
      `<div class="actions" style="margin-top:10px;">` +
      `<button type="button" class="btn btn-danger-outline" data-action="cancel" data-order-id="${escapeHTML(idStr)}">取消订单</button>` +
      `<button type="button" class="btn btn-primary" data-action="create-payment" data-order-id="${escapeHTML(idStr)}">拉起支付</button>` +
      `<button type="button" class="btn ${lateReady ? 'btn-warning' : 'btn-secondary'}" data-action="pay-succeed" data-order-id="${escapeHTML(idStr)}">${lateReady ? '迟到支付成功(测退款)' : '模拟支付成功'}</button>` +
      `<button type="button" class="btn btn-outline" data-action="pay-fail" data-order-id="${escapeHTML(idStr)}">模拟支付失败</button>` +
      `<button type="button" class="btn btn-outline" data-action="get-payment" data-order-id="${escapeHTML(idStr)}">查支付单</button>` +
      `<button type="button" class="btn btn-outline" data-action="get-refund" data-order-id="${escapeHTML(idStr)}">查退款单</button>` +
      `</div>${lateTip}${payHtml}${refundHtml}${cbHtml}`;
  }

  async function resolvePaymentNo(orderId) {
    const idStr = String(orderId);
    const cached = state.paymentByOrderId.get(idStr);
    if (cached && cached.paymentNo) return cached.paymentNo;

    const res = await API.getPayment(idStr);
    if (res.ok && res.data && res.data.paymentNo) {
      state.paymentByOrderId.set(idStr, res.data);
      return res.data.paymentNo;
    }
    logNotice('log-warn', `订单 #${idStr} 暂无支付单，请先点击「拉起支付」生成 paymentNo`);
    return '';
  }

  async function handleOrderAction(action, orderId) {
    const idStr = String(orderId || '').trim();
    if (!idStr) return;
    state.selectedOrderId = idStr;

    if (action === 'detail') {
      const res = await API.getOrder(idStr);
      if (res.ok && res.data) {
        state.ordersById.set(idStr, res.data);
      }
      renderOrderList(Array.from(state.ordersById.values()));
      renderOrderDetail(idStr);
      return;
    }

    if (action === 'cancel') {
      const res = await API.cancelOrder(idStr);
      if (res.ok && res.data) {
        state.ordersById.set(idStr, res.data);
        logNotice('log-ok', `订单 #${idStr} 已取消（若此前已拉起支付，仍保留 paymentNo 可点「迟到支付成功」测试 LATE_PAYMENT 退款）`);
        if (state.selectedSkuId) loadSKUDetail(state.selectedSkuId);
      }
      await loadOrders();
      renderOrderDetail(idStr);
      return;
    }

    if (action === 'create-payment') {
      const res = await API.createPayment(idStr);
      if (res.ok && res.data && res.data.paymentNo) {
        state.paymentByOrderId.set(idStr, res.data);
        logNotice('log-ok', `已创建并记住支付单 paymentNo=${res.data.paymentNo}（可立即支付，或先取消订单再点迟到支付成功测退款）`);
      }
      renderOrderList(Array.from(state.ordersById.values()));
      renderOrderDetail(idStr);
      return;
    }

    if (action === 'pay-succeed' || action === 'pay-fail') {
      const paymentNo = await resolvePaymentNo(idStr);
      if (!paymentNo) return;
      const succeed = action === 'pay-succeed';
      const res = await API.demoCompletePayment(paymentNo, succeed);
      if (res.ok && res.data) {
        state.lastCallbackByOrderId.set(idStr, res.data);
        if (res.data.latePaymentRefund) {
          state.refundByOrderId.set(idStr, res.data.latePaymentRefund);
          logNotice('log-warn', `触发迟到支付自动退款！refundNo=${res.data.latePaymentRefund.refundNo} (${res.data.latePaymentRefund.reason})`);
        }
        const payRes = await API.getPayment(idStr);
        if (payRes.ok && payRes.data) {
          state.paymentByOrderId.set(idStr, payRes.data);
        }
        if (state.selectedSkuId) loadSKUDetail(state.selectedSkuId);
      }
      await loadOrders();
      renderOrderDetail(idStr);
      return;
    }

    if (action === 'get-payment') {
      const res = await API.getPayment(idStr);
      if (res.ok && res.data) {
        state.paymentByOrderId.set(idStr, res.data);
      }
      renderOrderList(Array.from(state.ordersById.values()));
      renderOrderDetail(idStr);
      return;
    }

    if (action === 'get-refund') {
      const res = await API.getRefund(idStr);
      if (res.ok && res.data) {
        state.refundByOrderId.set(idStr, res.data);
      }
      renderOrderDetail(idStr);
    }
  }

  async function handleCreateMerchant() {
    const name = ($('merchant-name')?.value || '').trim();
    const webhookUrl = ($('merchant-webhook-url')?.value || '').trim();
    const webhookSecret = ($('merchant-webhook-secret')?.value || '').trim();
    if (!name) {
      logNotice('log-warn', '请填写商家名称');
      return;
    }
    const res = await API.createMerchant(name, webhookUrl, webhookSecret);
    if (res.ok) {
      updateAuthUI();
      logNotice('log-ok', '开通商家成功，本地 JWT 已自动升级为 MERCHANT 角色');
    }
  }

  async function handleUpdateWebhook() {
    const webhookUrl = ($('merchant-webhook-url')?.value || '').trim();
    const webhookSecret = ($('merchant-webhook-secret')?.value || '').trim();
    const res = await API.updateWebhook(webhookUrl, webhookSecret);
    if (res.ok) {
      logNotice('log-ok', '商户 Webhook 配置已更新');
    }
  }

  async function handleCreateSKU() {
    const title = ($('sku-title')?.value || '').trim();
    const priceFen = Number($('sku-price-fen')?.value);
    const initialStock = Number($('sku-stock')?.value || 0);
    const status = $('sku-status')?.value || 'ON_SALE';
    const saleMode = $('sku-sale-mode')?.value || 'NORMAL';
    const saleStartAt = ($('sku-sale-start')?.value || '').trim();
    const saleEndAt = ($('sku-sale-end')?.value || '').trim();

    if (!title || !Number.isFinite(priceFen) || priceFen <= 0) {
      logNotice('log-warn', '请填写商品标题和正整数价格（分）');
      return;
    }
    const payload = { title, priceFen, initialStock, status, saleMode };
    if (saleStartAt) payload.saleStartAt = saleStartAt;
    if (saleEndAt) payload.saleEndAt = saleEndAt;

    const res = await API.createSKU(payload);
    if (res.ok && res.data && res.data.sku) {
      const newId = String(res.data.sku.id);
      if ($('edit-sku-id')) $('edit-sku-id').value = newId;
      if ($('adj-sku-id')) $('adj-sku-id').value = newId;
      logNotice('log-ok', `创建 SKU #${newId} 成功，已自动填入下方编辑/调库 SKU ID`);
      loadSKUs();
    }
  }

  async function handleUpdateSKU() {
    const id = ($('edit-sku-id')?.value || '').trim();
    if (!id) {
      logNotice('log-warn', '请填写要修改的目标 SKU ID');
      return;
    }
    const payload = {};
    const title = ($('edit-sku-title')?.value || '').trim();
    const priceRaw = ($('edit-sku-price')?.value || '').trim();
    const status = ($('edit-sku-status')?.value || '').trim();

    if (title) payload.title = title;
    if (priceRaw !== '') {
      const priceNum = Number(priceRaw);
      if (!Number.isFinite(priceNum) || priceNum <= 0) {
        logNotice('log-warn', '新价格必须为正整数（分）');
        return;
      }
      payload.priceFen = priceNum;
    }
    if (status) payload.status = status;

    if (Object.keys(payload).length === 0) {
      logNotice('log-warn', '请至少填写一项要修改的字段（标题、价格或状态）');
      return;
    }

    const res = await API.updateSKU(id, payload);
    if (res.ok) {
      logNotice('log-ok', `SKU #${id} 修改成功，Redis 静态缓存已失效`);
      loadSKUs();
      if (String(state.selectedSkuId) === id) loadSKUDetail(id);
    }
  }

  async function handleAdjustStock() {
    const id = ($('adj-sku-id')?.value || '').trim();
    const delta = Number($('adj-delta')?.value);
    if (!id || !Number.isFinite(delta) || delta === 0) {
      logNotice('log-warn', '请填写调库 SKU ID 及非零库存变动量');
      return;
    }
    const res = await API.adjustStock(id, delta);
    if (res.ok && res.data) {
      logNotice('log-ok', `SKU #${id} 库存调整成功：available=${res.data.available}, total=${res.data.totalStock}`);
      if (String(state.selectedSkuId) === id) loadSKUDetail(id);
    }
  }

  function renderDeliveries(list) {
    const box = $('delivery-list');
    if (!box) return;
    if (!Array.isArray(list) || list.length === 0) {
      box.innerHTML = '<p class="empty-tip">暂无 Webhook 投递记录（买家支付成功后由 Outbox → Kafka 异步投递）。</p>';
      return;
    }
    box.innerHTML = list
      .map((d) => {
        const httpTag = d.lastHttpStatus
          ? `<span class="badge ${d.lastHttpStatus >= 200 && d.lastHttpStatus < 300 ? 'badge-ok' : 'badge-err'}">HTTP ${escapeHTML(d.lastHttpStatus)}</span>`
          : '';
        const errHtml = d.lastError
          ? `<div class="card-sub" style="color:#b91c1c;">最近错误：${escapeHTML(d.lastError)}</div>`
          : '';
        return (
          `<div class="delivery-card">` +
          `<div class="actions" style="justify-content:space-between;margin-bottom:4px;">` +
          `<strong>投递 #${escapeHTML(d.id)} · 订单 #${escapeHTML(d.orderId)}</strong>` +
          `<div class="actions"><span class="badge ${statusBadgeClass(d.status)}">${escapeHTML(d.status)}</span>${httpTag}` +
          `<span class="badge badge-muted">重试 ${escapeHTML(d.attempts)} 次</span></div></div>` +
          `<div class="card-sub">eventId：<code>${escapeHTML(d.eventId)}</code></div>` +
          `<div class="card-sub">目标：<code>${escapeHTML(d.targetUrl)}</code> · 送达：${escapeHTML(formatTime(d.deliveredAt || d.updatedAt))}</div>` +
          `${errHtml}</div>`
        );
      })
      .join('');
  }

  async function loadDeliveries() {
    const res = await API.listDeliveries(30);
    if (!res.ok) {
      const box = $('delivery-list');
      if (box) box.innerHTML = `<p class="empty-tip">查询投递日志失败（HTTP ${escapeHTML(res.status)}）：${escapeHTML(res.message || res.code)}</p>`;
      return;
    }
    renderDeliveries(Array.isArray(res.data) ? res.data : []);
  }

  function getMockBaseUrl() {
    return ($('mock-base-url')?.value || 'http://127.0.0.1:8089').trim();
  }

  function renderMockStats(res) {
    const box = $('mock-stats-box');
    if (!box) return;
    if (!res || !res.ok || !res.data) {
      const msg = (res && (res.message || res.code)) || '无法连接 MockWebhook (:8089)';
      box.innerHTML =
        `<p class="empty-tip">获取 MockWebhook 统计失败：${escapeHTML(msg)}<br>` +
        `请确认 <code>mockwebhook</code> 已在 <code>${escapeHTML(getMockBaseUrl())}</code> 启动且允许跨域请求。</p>`;
      return;
    }
    const snap = res.data;
    const fault = snap.fault || {};
    const counts = snap.deliveryCounts || {};
    const eventKeys = Object.keys(counts);

    const eventsHtml =
      eventKeys.length > 0
        ? `<table><thead><tr><th>Event ID</th><th>成功接收次数</th></tr></thead><tbody>` +
          eventKeys
            .map((k) => `<tr><td><code>${escapeHTML(k)}</code></td><td>${escapeHTML(counts[k])}</td></tr>`)
            .join('') +
          `</tbody></table>`
        : '<p class="card-sub">尚未收到任何成功验签的 Webhook 事件。</p>';

    box.innerHTML =
      `<div class="stats-grid">` +
      `<div class="stat-card"><span class="label">总请求 totalRequests</span><span class="value">${escapeHTML(snap.totalRequests ?? 0)}</span></div>` +
      `<div class="stat-card"><span class="label">成功接收 accepted</span><span class="value">${escapeHTML(snap.acceptedCount ?? 0)}</span></div>` +
      `<div class="stat-card"><span class="label">故障失败 failed</span><span class="value">${escapeHTML(snap.failedCount ?? 0)}</span></div>` +
      `<div class="stat-card"><span class="label">唯一事件 uniqueEvents</span><span class="value">${escapeHTML(snap.uniqueEventCount ?? 0)}</span></div>` +
      `</div>` +
      `<div class="actions" style="margin-bottom:10px;">` +
      `<span class="badge ${fault.down ? 'badge-err' : 'badge-ok'}">down: ${escapeHTML(Boolean(fault.down))}</span>` +
      `<span class="badge badge-info">delayMs: ${escapeHTML(fault.delayMs ?? 0)}</span>` +
      `<span class="badge badge-warn">failRate: ${escapeHTML(fault.failRate ?? 0)}</span>` +
      `<span class="badge badge-warn">failNextN: ${escapeHTML(fault.failNextN ?? 0)}</span>` +
      `${fault.requireHmacSecret ? '<span class="badge badge-info">HMAC 校验开启</span>' : ''}` +
      `</div>${eventsHtml}`;
  }

  async function handleApplyFault() {
    const payload = {
      delayMs: Math.max(0, Number($('mock-delay-ms')?.value || 0)),
      failRate: Math.min(1, Math.max(0, Number($('mock-fail-rate')?.value || 0))),
      failNextN: Math.max(0, Number($('mock-fail-next-n')?.value || 0)),
      down: Boolean($('mock-down')?.checked),
    };
    const res = await API.mockApplyFault(getMockBaseUrl(), payload);
    renderMockStats(res);
  }

  async function handleRefreshMockStats() {
    const res = await API.mockStats(getMockBaseUrl());
    renderMockStats(res);
  }

  async function handleResetMockStats() {
    const res = await API.mockApplyFault(getMockBaseUrl(), { resetStats: true });
    renderMockStats(res);
  }

  function bindEvents() {
    $('btn-refresh-health')?.addEventListener('click', loadHealthz);
    $('btn-register')?.addEventListener('click', handleRegister);
    $('btn-login')?.addEventListener('click', handleLogin);
    $('btn-logout')?.addEventListener('click', handleLogout);
    $('auth-password')?.addEventListener('keydown', (e) => {
      if (e.key === 'Enter') handleLogin();
    });

    $$('.tab-btn[data-tab]').forEach((btn) => {
      btn.addEventListener('click', () => switchTab(btn.dataset.tab));
    });

    $('btn-load-skus')?.addEventListener('click', loadSKUs);
    $('btn-refresh-sku-detail')?.addEventListener('click', () => loadSKUDetail());
    $('btn-new-idem')?.addEventListener('click', () => {
      if ($('order-idem-key')) $('order-idem-key').value = newIdemKey('order');
    });
    $('btn-create-order')?.addEventListener('click', handleCreateOrder);
    $('btn-burst-orders')?.addEventListener('click', handleBurstOrders);

    $('sku-list')?.addEventListener('click', (e) => {
      const card = e.target.closest('[data-sku-id]');
      if (!card) return;
      selectSKU(card.dataset.skuId, card.dataset.skuPrice);
    });

    $('btn-load-orders')?.addEventListener('click', loadOrders);
    const onOrderClick = (e) => {
      const btn = e.target.closest('button[data-action][data-order-id]');
      if (!btn) return;
      handleOrderAction(btn.dataset.action, btn.dataset.orderId);
    };
    $('order-list')?.addEventListener('click', onOrderClick);
    $('order-detail-box')?.addEventListener('click', onOrderClick);

    $('btn-create-merchant')?.addEventListener('click', handleCreateMerchant);
    $('btn-update-webhook')?.addEventListener('click', handleUpdateWebhook);
    $('btn-create-sku')?.addEventListener('click', handleCreateSKU);
    $('btn-update-sku')?.addEventListener('click', handleUpdateSKU);
    $('btn-adjust-stock')?.addEventListener('click', handleAdjustStock);
    $('btn-load-deliveries')?.addEventListener('click', loadDeliveries);

    $('btn-apply-fault')?.addEventListener('click', handleApplyFault);
    $('btn-refresh-mock-stats')?.addEventListener('click', handleRefreshMockStats);
    $('btn-reset-mock-stats')?.addEventListener('click', handleResetMockStats);
    $('btn-clear-log')?.addEventListener('click', clearLog);
  }

  function init() {
    if (!API) return;
    if ($('order-idem-key') && !$('order-idem-key').value.trim()) {
      $('order-idem-key').value = newIdemKey('order');
    }
    updateAuthUI();
    bindEvents();
    loadHealthz();
    loadSKUs();
    if (API.getToken()) {
      loadOrders();
    }
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', init);
  } else {
    init();
  }
})();

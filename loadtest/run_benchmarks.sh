#!/usr/bin/env bash
set -euo pipefail

# Ensure local benchmark traffic (curl, k6, Go http.Client) never routes through a host HTTP proxy.
unset http_proxy https_proxy all_proxy HTTP_PROXY HTTPS_PROXY ALL_PROXY
export NO_PROXY="127.0.0.1,localhost"
export no_proxy="127.0.0.1,localhost"

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
LOADTEST_DIR="${ROOT_DIR}/loadtest"
RESULTS_DIR="${LOADTEST_DIR}/results"

GO="${GO:-$(which go 2>/dev/null || echo "${HOME}/.local/go/bin/go")}"
K6="${K6:-$(which k6 2>/dev/null || echo "${HOME}/.local/bin/k6")}"

if [[ ! -x "${GO}" ]]; then
  echo "ERROR: go binary not found or not executable: ${GO}" >&2
  exit 1
fi
if [[ ! -x "${K6}" ]]; then
  echo "ERROR: k6 binary not found or not executable: ${K6}" >&2
  exit 1
fi
if ! command -v python3 >/dev/null 2>&1; then
  echo "ERROR: python3 is required for JSON parsing and summary generation" >&2
  exit 1
fi

mkdir -p "${RESULTS_DIR}"

GOTRADE_BIN="/tmp/gotrade-bin"
MOCKWEBHOOK_BIN="/tmp/mockwebhook-bin"
BASE_URL="http://127.0.0.1:8080"
MOCKWEBHOOK_URL="http://127.0.0.1:8089"
PAYMENT_HMAC_SECRET="${PAYMENT_HMAC_SECRET:-gotrade-dev-hmac-secret-change-in-prod}"

GOTRADE_PID=""
MOCKWEBHOOK_PID=""

stop_gotrade() {
  if [[ -n "${GOTRADE_PID}" ]] && kill -0 "${GOTRADE_PID}" 2>/dev/null; then
    kill "${GOTRADE_PID}" 2>/dev/null || true
    for _ in $(seq 1 30); do
      if ! kill -0 "${GOTRADE_PID}" 2>/dev/null; then
        break
      fi
      sleep 0.2
    done
    if kill -0 "${GOTRADE_PID}" 2>/dev/null; then
      kill -9 "${GOTRADE_PID}" 2>/dev/null || true
    fi
    wait "${GOTRADE_PID}" 2>/dev/null || true
  fi
  GOTRADE_PID=""
}

stop_mockwebhook() {
  if [[ -n "${MOCKWEBHOOK_PID}" ]] && kill -0 "${MOCKWEBHOOK_PID}" 2>/dev/null; then
    kill "${MOCKWEBHOOK_PID}" 2>/dev/null || true
    for _ in $(seq 1 20); do
      if ! kill -0 "${MOCKWEBHOOK_PID}" 2>/dev/null; then
        break
      fi
      sleep 0.2
    done
    if kill -0 "${MOCKWEBHOOK_PID}" 2>/dev/null; then
      kill -9 "${MOCKWEBHOOK_PID}" 2>/dev/null || true
    fi
    wait "${MOCKWEBHOOK_PID}" 2>/dev/null || true
  fi
  MOCKWEBHOOK_PID=""
}

cleanup() {
  stop_gotrade
  stop_mockwebhook
}
trap cleanup EXIT

wait_for_health() {
  local name="$1"
  local url="$2"
  local max_attempts="${3:-60}"

  for i in $(seq 1 "${max_attempts}"); do
    if curl -fsS "${url}" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.5
  done
  echo "ERROR: ${name} did not become healthy at ${url}" >&2
  return 1
}

start_mockwebhook() {
  stop_mockwebhook
  echo "==> Starting mockwebhook on :8089 ..."
  MOCK_WEBHOOK_ADDR=":8089" "${MOCKWEBHOOK_BIN}" >"${RESULTS_DIR}/mockwebhook.log" 2>&1 &
  MOCKWEBHOOK_PID=$!
  wait_for_health "mockwebhook" "${MOCKWEBHOOK_URL}/healthz" 40
}

# start_gotrade accepts env overrides such as:
#   CACHE_ENABLED=false RATE_LIMIT_ENABLED=false SYNC_WEBHOOK_FOR_BENCH=false WORKER_ENABLED=true
start_gotrade() {
  stop_gotrade
  echo "==> Starting gotrade ($*) ..."
  env \
    APP_ENV=dev \
    HTTP_ADDR=":8080" \
    CACHE_ENABLED=true \
    RATE_LIMIT_ENABLED=false \
    RATE_LIMIT_USER_LIMIT=10 \
    RATE_LIMIT_ACTIVITY_LIMIT=200 \
    SYNC_WEBHOOK_FOR_BENCH=false \
    WORKER_ENABLED=true \
    PAYMENT_HMAC_SECRET="${PAYMENT_HMAC_SECRET}" \
    DEFAULT_MOCK_WEBHOOK_URL="${MOCKWEBHOOK_URL}/webhook/orders" \
    "$@" \
    "${GOTRADE_BIN}" >"${RESULTS_DIR}/gotrade.log" 2>&1 &
  GOTRADE_PID=$!
  wait_for_health "gotrade" "${BASE_URL}/healthz" 60
}

mysql_com_select() {
  docker exec gotrade-mysql mysql -ugotrade -pgotrade123 -Nse "SHOW GLOBAL STATUS LIKE 'Com_select'" 2>/dev/null | awk '{print $2}'
}

json_extract() {
  local expr="$1"
  python3 -c "import json, sys; data = json.load(sys.stdin); print(${expr})"
}

api_post() {
  local path="$1"
  local body="$2"
  local token="${3:-}"
  local resp http_code resp_body

  if [[ -n "${token}" ]]; then
    resp="$(curl -sS -w '\n%{http_code}' -X POST "${BASE_URL}${path}" \
      -H 'Content-Type: application/json' \
      -H "Authorization: Bearer ${token}" \
      -d "${body}")"
  else
    resp="$(curl -sS -w '\n%{http_code}' -X POST "${BASE_URL}${path}" \
      -H 'Content-Type: application/json' \
      -d "${body}")"
  fi

  http_code="$(printf '%s\n' "${resp}" | tail -n1)"
  resp_body="$(printf '%s\n' "${resp}" | sed '$d')"
  if [[ "${http_code}" -lt 200 || "${http_code}" -ge 300 ]]; then
    echo "ERROR: POST ${path} failed with HTTP ${http_code}: ${resp_body}" >&2
    exit 1
  fi
  printf '%s' "${resp_body}"
}

set_mockwebhook_fault() {
  local payload="$1"
  curl -fsS -X POST "${MOCKWEBHOOK_URL}/admin/fault" \
    -H 'Content-Type: application/json' \
    -d "${payload}" >/dev/null
}

run_k6() {
  local label="$1"
  local summary_file="$2"
  local script_path="$3"
  local target_sku_id="$4"
  shift 4

  if [[ ! -f "${script_path}" ]]; then
    echo "ERROR: k6 script not found: ${script_path}" >&2
    exit 1
  fi

  echo "==> Running ${label}: ${script_path} (sku_id=${target_sku_id})"
  local rc=0
  "${K6}" run \
    --summary-trend-stats="avg,min,med,max,p(90),p(95),p(99)" \
    --summary-export="${summary_file}" \
    -e "BASE_URL=${BASE_URL}" \
    -e "MOCK_WEBHOOK_URL=${MOCKWEBHOOK_URL}" \
    -e "PAYMENT_HMAC_SECRET=${PAYMENT_HMAC_SECRET}" \
    -e "MERCHANT_TOKEN=${MERCHANT_TOKEN}" \
    -e "BUYER_TOKEN=${BUYER_TOKEN}" \
    -e "BUYER_TOKENS=${BUYER_TOKENS}" \
    -e "SKU_ID=${target_sku_id}" \
    -e "SKU_IDS=${SKU_IDS}" \
    -e "SKU_PRICE_FEN=19900" \
    "$@" \
    "${script_path}" || rc=$?

  if [[ "${rc}" -ne 0 && "${rc}" -ne 99 ]]; then
    echo "ERROR: k6 failed for ${label} with exit code ${rc}" >&2
    exit "${rc}"
  fi
  if [[ "${rc}" -eq 99 ]]; then
    echo "WARN: ${label} crossed one or more k6 thresholds (exit 99); summary still exported to ${summary_file}" >&2
  fi
}

echo "==> Building GoTrade V2 binaries..."
(
  cd "${ROOT_DIR}"
  "${GO}" build -o "${GOTRADE_BIN}" ./cmd/gotrade
  "${GO}" build -o "${MOCKWEBHOOK_BIN}" ./cmd/mockwebhook
)

start_mockwebhook
start_gotrade CACHE_ENABLED=true RATE_LIMIT_ENABLED=false SYNC_WEBHOOK_FOR_BENCH=false WORKER_ENABLED=true

echo "==> Seeding benchmark merchant, 10 buyers, and 4 high-stock ON_SALE SKUs..."
RUN_ID="$(date +%s)_$$"
PASS="BenchPass123!"

MERCHANT_USER="bench_merchant_${RUN_ID}"
api_post "/api/v1/auth/register" "{\"username\":\"${MERCHANT_USER}\",\"password\":\"${PASS}\"}" >/dev/null
MERCHANT_LOGIN_RESP="$(api_post "/api/v1/auth/login" "{\"username\":\"${MERCHANT_USER}\",\"password\":\"${PASS}\"}")"
MERCHANT_BASE_TOKEN="$(printf '%s' "${MERCHANT_LOGIN_RESP}" | json_extract "data['data']['token']")"

MERCHANT_CREATE_RESP="$(api_post "/api/v1/merchants" \
  "{\"name\":\"Bench Merchant ${RUN_ID}\",\"webhookUrl\":\"http://127.0.0.1:8089/webhook/orders\"}" \
  "${MERCHANT_BASE_TOKEN}")"
MERCHANT_TOKEN="$(printf '%s' "${MERCHANT_CREATE_RESP}" | json_extract "data['data']['token']")"
MERCHANT_ID="$(printf '%s' "${MERCHANT_CREATE_RESP}" | json_extract "data['data']['merchant']['id']")"

BUYER_TOKENS_ARR=()
for i in $(seq 1 10); do
  BUYER_USER="bench_buyer_${RUN_ID}_${i}"
  api_post "/api/v1/auth/register" "{\"username\":\"${BUYER_USER}\",\"password\":\"${PASS}\"}" >/dev/null
  LOGIN_RESP="$(api_post "/api/v1/auth/login" "{\"username\":\"${BUYER_USER}\",\"password\":\"${PASS}\"}")"
  TOKEN="$(printf '%s' "${LOGIN_RESP}" | json_extract "data['data']['token']")"
  BUYER_TOKENS_ARR+=("${TOKEN}")
done
BUYER_TOKEN="${BUYER_TOKENS_ARR[0]}"
BUYER_TOKENS="$(IFS=,; echo "${BUYER_TOKENS_ARR[*]}")"

SKU_IDS_ARR=()
for i in $(seq 1 4); do
  SKU_RESP="$(api_post "/api/v1/merchant/skus" \
    "{\"title\":\"Bench Hot SKU ${RUN_ID} #${i}\",\"priceFen\":19900,\"status\":\"ON_SALE\",\"saleMode\":\"NORMAL\",\"initialStock\":100000}" \
    "${MERCHANT_TOKEN}")"
  SKU_ID="$(printf '%s' "${SKU_RESP}" | json_extract "data['data']['sku']['id']")"
  SKU_IDS_ARR+=("${SKU_ID}")
done
SKU_A="${SKU_IDS_ARR[0]}"
SKU_B="${SKU_IDS_ARR[1]}"
SKU_C="${SKU_IDS_ARR[2]}"
SKU_D="${SKU_IDS_ARR[3]}"
SKU_IDS="$(IFS=,; echo "${SKU_IDS_ARR[*]}")"

# Seed 20 dedicated SKUs for Benchmark B (1 per VU) so Sync vs Async Webhook latency
# is measured cleanly without single-SKU InnoDB row-lock serialization noise.
B_SKU_IDS_ARR=()
for i in $(seq 1 20); do
  BSKU_RESP="$(api_post "/api/v1/merchant/skus" \
    "{\"title\":\"Bench Webhook SKU ${RUN_ID} #${i}\",\"priceFen\":19900,\"status\":\"ON_SALE\",\"saleMode\":\"NORMAL\",\"initialStock\":100000}" \
    "${MERCHANT_TOKEN}")"
  BSKU_ID="$(printf '%s' "${BSKU_RESP}" | json_extract "data['data']['sku']['id']")"
  B_SKU_IDS_ARR+=("${BSKU_ID}")
done
B_SKU_IDS="$(IFS=,; echo "${B_SKU_IDS_ARR[*]}")"

echo "    Seeded merchant_id=${MERCHANT_ID}, buyers=${#BUYER_TOKENS_ARR[@]}, sku_ids=${SKU_IDS}"

# ---------------------------------------------------------------------------
# Benchmark A1 vs A2: Cache OFF vs Cache ON (with MySQL Com_select delta)
# ---------------------------------------------------------------------------
start_gotrade CACHE_ENABLED=false RATE_LIMIT_ENABLED=false SYNC_WEBHOOK_FOR_BENCH=false WORKER_ENABLED=true
A1_SELECT_BEFORE="$(mysql_com_select)"
run_k6 "A1 (Cache OFF)" "${RESULTS_DIR}/a1_cache_off.json" "${LOADTEST_DIR}/bench_cache_read_mix.js" "${SKU_A}"
A1_SELECT_AFTER="$(mysql_com_select)"
A1_SELECT_DELTA=$((A1_SELECT_AFTER - A1_SELECT_BEFORE))
echo "    A1 MySQL Com_select delta: ${A1_SELECT_DELTA} (${A1_SELECT_BEFORE} -> ${A1_SELECT_AFTER})"

start_gotrade CACHE_ENABLED=true RATE_LIMIT_ENABLED=false SYNC_WEBHOOK_FOR_BENCH=false WORKER_ENABLED=true
A2_SELECT_BEFORE="$(mysql_com_select)"
run_k6 "A2 (Cache ON)" "${RESULTS_DIR}/a2_cache_on.json" "${LOADTEST_DIR}/bench_cache_read_mix.js" "${SKU_A}"
A2_SELECT_AFTER="$(mysql_com_select)"
A2_SELECT_DELTA=$((A2_SELECT_AFTER - A2_SELECT_BEFORE))
echo "    A2 MySQL Com_select delta: ${A2_SELECT_DELTA} (${A2_SELECT_BEFORE} -> ${A2_SELECT_AFTER})"

# ---------------------------------------------------------------------------
# Benchmark B1 vs B2: Sync 500ms Webhook vs Async Outbox+Kafka 500ms Webhook
# ---------------------------------------------------------------------------
set_mockwebhook_fault '{"delayMs":500,"failRate":0,"failNextN":0,"down":false,"resetStats":true}'
start_gotrade CACHE_ENABLED=true RATE_LIMIT_ENABLED=false SYNC_WEBHOOK_FOR_BENCH=true WORKER_ENABLED=true
run_k6 "B1 (Sync 500ms Webhook)" "${RESULTS_DIR}/b1_webhook_sync.json" "${LOADTEST_DIR}/bench_webhook_async.js" "${SKU_B}" -e "B_SKU_IDS=${B_SKU_IDS}"

set_mockwebhook_fault '{"delayMs":500,"failRate":0,"failNextN":0,"down":false,"resetStats":true}'
start_gotrade CACHE_ENABLED=true RATE_LIMIT_ENABLED=false SYNC_WEBHOOK_FOR_BENCH=false WORKER_ENABLED=true
run_k6 "B2 (Async Outbox+Kafka 500ms Webhook)" "${RESULTS_DIR}/b2_webhook_async.json" "${LOADTEST_DIR}/bench_webhook_async.js" "${SKU_B}" -e "B_SKU_IDS=${B_SKU_IDS}"

# Reset mockwebhook delay to 0 after B1/B2
set_mockwebhook_fault '{"delayMs":0,"failRate":0,"failNextN":0,"down":false}'

# ---------------------------------------------------------------------------
# Benchmark C: Redis Lua Rate Limit
# ---------------------------------------------------------------------------
start_gotrade \
  CACHE_ENABLED=true \
  RATE_LIMIT_ENABLED=true \
  RATE_LIMIT_USER_LIMIT=10 \
  RATE_LIMIT_ACTIVITY_LIMIT=200 \
  SYNC_WEBHOOK_FOR_BENCH=false \
  WORKER_ENABLED=true
run_k6 "C (Redis Lua Rate Limit)" "${RESULTS_DIR}/c_ratelimit.json" "${LOADTEST_DIR}/bench_ratelimit.js" "${SKU_C}"

# ---------------------------------------------------------------------------
# Benchmark D: Hot SKU TPS Baseline
# ---------------------------------------------------------------------------
start_gotrade CACHE_ENABLED=true RATE_LIMIT_ENABLED=false SYNC_WEBHOOK_FOR_BENCH=false WORKER_ENABLED=true
run_k6 "D (Hot SKU TPS Baseline)" "${RESULTS_DIR}/d_hot_sku_tps.json" "${LOADTEST_DIR}/bench_hot_sku_tps.js" "${SKU_D}"

# ---------------------------------------------------------------------------
# Generate Markdown Summary Report
# ---------------------------------------------------------------------------
echo "==> Generating ${RESULTS_DIR}/summary.md ..."
RESULTS_DIR="${RESULTS_DIR}" \
A1_SELECT_DELTA="${A1_SELECT_DELTA}" \
A2_SELECT_DELTA="${A2_SELECT_DELTA}" \
RUN_ID="${RUN_ID}" \
SKU_IDS="${SKU_IDS}" \
python3 - <<'PYEOF'
import json
import os
from datetime import datetime, timezone

results_dir = os.environ["RESULTS_DIR"]
a1_sel = int(os.environ.get("A1_SELECT_DELTA", "0") or 0)
a2_sel = int(os.environ.get("A2_SELECT_DELTA", "0") or 0)
run_id = os.environ.get("RUN_ID", "")
sku_ids = os.environ.get("SKU_IDS", "")

cases = [
    ("A1: Cache OFF (Read Mix)", "a1_cache_off.json"),
    ("A2: Cache ON (Read Mix)", "a2_cache_on.json"),
    ("B1: Sync 500ms Webhook", "b1_webhook_sync.json"),
    ("B2: Async Outbox+Kafka 500ms Webhook", "b2_webhook_async.json"),
    ("C: Redis Lua Rate Limit", "c_ratelimit.json"),
    ("D: Hot SKU TPS Baseline", "d_hot_sku_tps.json"),
]

def metric_vals(data, name):
    m = data.get("metrics", {}).get(name, {})
    return m.get("values", m) if isinstance(m, dict) else {}

def fmt_num(val, digits=2):
    if val is None:
        return "N/A"
    return f"{float(val):.{digits}f}"

def fmt_int(val):
    if val is None:
        return "N/A"
    return f"{int(round(float(val))):,}"

def fmt_pct(val):
    if val is None:
        return "N/A"
    return f"{float(val) * 100:.2f}%"

def extract_notes(data, filename):
    metrics = data.get("metrics", {})
    notes = []
    if filename in ("a1_cache_off.json", "a2_cache_on.json"):
        if filename == "a1_cache_off.json":
            notes.append(f"Com_select Δ={a1_sel:,}")
        else:
            reduction = ((a1_sel - a2_sel) / a1_sel * 100.0) if a1_sel > 0 else 0.0
            notes.append(f"Com_select Δ={a2_sel:,} ({reduction:.1f}% offload)")
        hits = metric_vals(data, "cache_hits").get("count", 0) or 0
        misses = metric_vals(data, "cache_misses").get("count", 0) or 0
        total_reads = hits + misses
        if total_reads > 0:
            notes.append(f"cache_hit={hits / total_reads * 100:.1f}%")
        sku_ms = metric_vals(data, "sku_detail_ms")
        if sku_ms:
            notes.append(f"sku_detail P95={fmt_num(sku_ms.get('p(95)'))}ms")
        ord_ms = metric_vals(data, "order_create_ms")
        if ord_ms:
            notes.append(f"order_create P95={fmt_num(ord_ms.get('p(95)'))}ms")
    elif filename in ("b1_webhook_sync.json", "b2_webhook_async.json"):
        cb_ms = metric_vals(data, "payment_callback_ms")
        cb_ok = metric_vals(data, "payment_callback_ok")
        if cb_ms:
            notes.append(
                f"callback avg={fmt_num(cb_ms.get('avg'))}ms / P95={fmt_num(cb_ms.get('p(95)'))}ms / P99={fmt_num(cb_ms.get('p(99)'))}ms"
            )
        if cb_ok:
            notes.append(f"callback_ok={fmt_int(cb_ok.get('count'))}")
    elif filename == "c_ratelimit.json":
        allowed = metric_vals(data, "allowed_orders").get("count")
        limited = metric_vals(data, "rate_limited_429").get("count")
        other = metric_vals(data, "other_errors").get("count")
        ratio = metric_vals(data, "rate_limited_ratio").get("value")
        if ratio is None:
            ratio = metric_vals(data, "rate_limited_ratio").get("rate")
        notes.append(f"allowed={fmt_int(allowed)}, 429={fmt_int(limited)} ({fmt_pct(ratio)}), other_err={fmt_int(other)}")
    elif filename == "d_hot_sku_tps.json":
        created = metric_vals(data, "orders_created")
        hot_ms = metric_vals(data, "hot_order_ms")
        if created:
            notes.append(f"orders_created={fmt_int(created.get('count'))} ({fmt_num(created.get('rate'))} orders/s)")
        if hot_ms:
            notes.append(f"hot_order P95={fmt_num(hot_ms.get('p(95)'))}ms / P99={fmt_num(hot_ms.get('p(99)'))}ms")
    return "; ".join(notes) if notes else "-"

rows = []
parsed = {}
for label, fname in cases:
    fpath = os.path.join(results_dir, fname)
    with open(fpath, "r", encoding="utf-8") as f:
        data = json.load(f)
    parsed[fname] = data

    reqs = metric_vals(data, "http_reqs")
    dur = metric_vals(data, "http_req_duration")
    failed = metric_vals(data, "http_req_failed")

    fail_ratio = failed.get("value")
    if fail_ratio is None:
        fail_ratio = failed.get("rate")
    if fail_ratio is None and "passes" in failed and "fails" in failed:
        total_f = float(failed["passes"]) + float(failed["fails"])
        fail_ratio = (float(failed["passes"]) / total_f) if total_f > 0 else 0.0

    rows.append(
        "| {label} | {count} | {qps} | {avg} | {p95} | {p99} | {err} | {notes} |".format(
            label=label,
            count=fmt_int(reqs.get("count")),
            qps=fmt_num(reqs.get("rate")),
            avg=fmt_num(dur.get("avg")),
            p95=fmt_num(dur.get("p(95)")),
            p99=fmt_num(dur.get("p(99)")),
            err=fmt_pct(fail_ratio),
            notes=extract_notes(data, fname),
        )
    )

ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
lines = [
    "# GoTrade V2 k6 Benchmark Summary",
    "",
    f"- **Generated At**: {ts}",
    f"- **Run ID**: `{run_id}`",
    f"- **Seeded SKUs**: `{sku_ids}` (initialStock=100000, priceFen=19900)",
    "",
    "| Benchmark | Total Reqs | QPS (req/s) | Avg (ms) | P95 (ms) | P99 (ms) | Error Rate | Notes |",
    "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |",
    *rows,
    "",
    "## MySQL Read Offload Comparison (A1 vs A2)",
    "",
    f"- **A1 (Cache OFF) `Com_select` Δ**: `{a1_sel:,}`",
    f"- **A2 (Cache ON) `Com_select` Δ**: `{a2_sel:,}`",
]
if a1_sel > 0:
    delta_pct = (a1_sel - a2_sel) / a1_sel * 100.0
    lines.append(f"- **`Com_select` Reduction**: `{delta_pct:.2f}%`")

summary_path = os.path.join(results_dir, "summary.md")
with open(summary_path, "w", encoding="utf-8") as f:
    f.write("\n".join(lines) + "\n")

print("\n".join(lines))
PYEOF

echo "==> Done! Benchmark summary saved to ${RESULTS_DIR}/summary.md"

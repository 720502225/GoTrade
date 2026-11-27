#!/usr/bin/env bash
set -euo pipefail

# Bypass any host/Windows HTTP proxy when talking to local services.
unset http_proxy https_proxy all_proxy HTTP_PROXY HTTPS_PROXY ALL_PROXY

# GoTrade V2 - End-to-End Smoke & Interview Demo Script
# Assumes gotrade (:8080) and mockwebhook (:8089) are already running.
# Override endpoints via BASE_URL / WEBHOOK_URL if needed.

BASE_URL="${BASE_URL:-http://127.0.0.1:8080}"
WEBHOOK_URL="${WEBHOOK_URL:-http://127.0.0.1:8089}"
BASE_URL="${BASE_URL%/}"
WEBHOOK_URL="${WEBHOOK_URL%/}"

RUN_ID="$(date +%s)-$$"
MERCHANT_USER="merchant_${RUN_ID}"
BUYER_USER="buyer_${RUN_ID}"
DEMO_PASS="DemoPass123!"
WEBHOOK_SECRET="gotrade-demo-secret-${RUN_ID}"

# Colors (respect NO_COLOR / non-TTY)
if [[ -t 1 && -z "${NO_COLOR:-}" ]]; then
  C_RESET=$'\033[0m'
  C_BOLD=$'\033[1m'
  C_DIM=$'\033[2m'
  C_RED=$'\033[31m'
  C_GREEN=$'\033[32m'
  C_YELLOW=$'\033[33m'
  C_BLUE=$'\033[34m'
  C_CYAN=$'\033[36m'
else
  C_RESET="" C_BOLD="" C_DIM="" C_RED="" C_GREEN="" C_YELLOW="" C_BLUE="" C_CYAN=""
fi

# JSON parser selection (prefer jq, fallback to python3)
if command -v jq >/dev/null 2>&1; then
  JSON_TOOL="jq"
elif command -v python3 >/dev/null 2>&1; then
  JSON_TOOL="python3"
else
  echo "${C_RED}[ERROR] Either 'jq' or 'python3' is required to parse JSON responses.${C_RESET}" >&2
  exit 1
fi

if ! command -v curl >/dev/null 2>&1; then
  echo "${C_RED}[ERROR] 'curl' is required.${C_RESET}" >&2
  exit 1
fi

banner() {
  echo ""
  echo "${C_BOLD}${C_CYAN}================================================================${C_RESET}"
  echo "${C_BOLD}${C_CYAN}  GoTrade V2 End-to-End Demo  |  API: ${BASE_URL}${C_RESET}"
  echo "${C_BOLD}${C_CYAN}                              |  Webhook: ${WEBHOOK_URL}${C_RESET}"
  echo "${C_BOLD}${C_CYAN}================================================================${C_RESET}"
}

step() {
  echo ""
  echo "${C_BOLD}${C_BLUE}▶ [$1/7] $2${C_RESET}"
}

pass() {
  echo "  ${C_GREEN}✔${C_RESET} $1"
}

info() {
  echo "  ${C_DIM}• $1${C_RESET}"
}

fail() {
  echo "  ${C_RED}✖ $1${C_RESET}" >&2
  exit 1
}

# Extract a dot-separated JSON path (supports integer array indexes, e.g. data.0.status).
json_get() {
  local json="$1"
  local path="$2"
  if [[ "$JSON_TOOL" == "jq" ]]; then
    local jq_expr=""
    local IFS='.'
    local seg
    for seg in $path; do
      if [[ "$seg" =~ ^[0-9]+$ ]]; then
        jq_expr+="[$seg]"
      else
        jq_expr+=".\"${seg}\""
      fi
    done
    printf '%s' "$json" | jq -r "${jq_expr} | if . == null then \"\" else tostring end"
  else
    python3 -c '
import json, sys
data = json.loads(sys.argv[1])
cur = data
for part in sys.argv[2].split("."):
    if cur is None:
        break
    if isinstance(cur, list):
        idx = int(part)
        cur = cur[idx] if 0 <= idx < len(cur) else None
    elif isinstance(cur, dict):
        cur = cur.get(part)
    else:
        cur = None
if cur is None:
    sys.exit(0)
if isinstance(cur, bool):
    print("true" if cur else "false")
elif isinstance(cur, (dict, list)):
    print(json.dumps(cur, separators=(",", ":")))
else:
    print(cur)
' "$json" "$path"
  fi
}

# Extract webhook delivery status & HTTP code for a specific orderId (or eventId) from data[].
find_delivery_summary() {
  local json="$1"
  local order_id="$2"
  if [[ "$JSON_TOOL" == "jq" ]]; then
    printf '%s' "$json" | jq -r --argjson oid "$order_id" '
      (.data // [])
      | map(select(.orderId == $oid))
      | first
      | if . == null then "" else "\(.status)|\(.eventId)|\(.lastHttpStatus // "n/a")|\(.attempts)" end
    '
  else
    python3 -c '
import json, sys
data = json.loads(sys.argv[1]).get("data") or []
oid = int(sys.argv[2])
for item in data:
    if item.get("orderId") == oid:
        status = item.get("status") or ""
        event_id = item.get("eventId") or ""
        http_status = item.get("lastHttpStatus")
        http_str = "n/a" if http_status is None else str(http_status)
        attempts = item.get("attempts", 0)
        print("%s|%s|%s|%s" % (status, event_id, http_str, attempts))
        break
' "$json" "$order_id"
  fi
}

# Global response holders populated by http_req
HTTP_STATUS=""
HTTP_BODY=""

# Usage: http_req METHOD URL [BODY_JSON] [AUTH_TOKEN] [EXTRA_HEADER]
http_req() {
  local method="$1"
  local url="$2"
  local body="${3:-}"
  local token="${4:-}"
  local extra_header="${5:-}"

  local tmp_body
  tmp_body="$(mktemp)"
  local -a args=(-sS -o "$tmp_body" -w '%{http_code}' -X "$method")

  if [[ -n "$token" ]]; then
    args+=(-H "Authorization: Bearer ${token}")
  fi
  if [[ -n "$extra_header" ]]; then
    args+=(-H "$extra_header")
  fi
  if [[ -n "$body" ]]; then
    args+=(-H "Content-Type: application/json" -d "$body")
  fi

  HTTP_STATUS="$(curl "${args[@]}" "$url")" || {
    rm -f "$tmp_body"
    fail "Network error calling ${method} ${url} (is the server running?)"
  }
  HTTP_BODY="$(cat "$tmp_body")"
  rm -f "$tmp_body"
}

assert_status() {
  local expected="$1"
  local label="$2"
  if [[ "$HTTP_STATUS" != "$expected" ]]; then
    fail "${label}: expected HTTP ${expected}, got HTTP ${HTTP_STATUS} | body: ${HTTP_BODY}"
  fi
}

assert_eq() {
  local actual="$1"
  local expected="$2"
  local label="$3"
  if [[ "$actual" != "$expected" ]]; then
    fail "${label}: expected '${expected}', got '${actual}'"
  fi
}

banner

# ------------------------------------------------------------------------------
# 1. Health checks
# ------------------------------------------------------------------------------
step 1 "Health check (GoTrade API & Mock Webhook)"

http_req GET "${BASE_URL}/healthz"
assert_status 200 "GET /healthz"
pass "GoTrade API healthy (HTTP 200): ${HTTP_BODY}"

http_req GET "${WEBHOOK_URL}/healthz"
assert_status 200 "GET mockwebhook /healthz"
pass "Mock Webhook healthy (HTTP 200): ${HTTP_BODY}"

# Record baseline mockwebhook accepted count before demo events
http_req GET "${WEBHOOK_URL}/admin/stats"
assert_status 200 "GET /admin/stats (baseline)"
BASELINE_ACCEPTED="$(json_get "$HTTP_BODY" "acceptedCount")"
BASELINE_ACCEPTED="${BASELINE_ACCEPTED:-0}"
info "Mock Webhook baseline acceptedCount=${BASELINE_ACCEPTED}"

# ------------------------------------------------------------------------------
# 2. Register & login merchant user -> POST /api/v1/merchants
# ------------------------------------------------------------------------------
step 2 "Register & login merchant user -> onboard merchant & configure webhook"

http_req POST "${BASE_URL}/api/v1/auth/register" \
  "{\"username\":\"${MERCHANT_USER}\",\"password\":\"${DEMO_PASS}\"}"
assert_status 201 "Register merchant user"
pass "Registered user '${MERCHANT_USER}' (HTTP 201)"

http_req POST "${BASE_URL}/api/v1/auth/login" \
  "{\"username\":\"${MERCHANT_USER}\",\"password\":\"${DEMO_PASS}\"}"
assert_status 200 "Login merchant user"
MERCHANT_LOGIN_TOKEN="$(json_get "$HTTP_BODY" "data.token")"
[[ -n "$MERCHANT_LOGIN_TOKEN" ]] || fail "Missing data.token on merchant login"
pass "Logged in as '${MERCHANT_USER}' (initial role=$(json_get "$HTTP_BODY" "data.user.role"))"

http_req POST "${BASE_URL}/api/v1/merchants" \
  "{\"name\":\"GoTrade Demo Store ${RUN_ID}\",\"webhookUrl\":\"${WEBHOOK_URL}/webhook/orders\",\"webhookSecret\":\"${WEBHOOK_SECRET}\"}" \
  "$MERCHANT_LOGIN_TOKEN"
assert_status 201 "POST /api/v1/merchants"
MERCHANT_ID="$(json_get "$HTTP_BODY" "data.merchant.id")"
MERCHANT_TOKEN="$(json_get "$HTTP_BODY" "data.token")"
[[ -n "$MERCHANT_ID" && -n "$MERCHANT_TOKEN" ]] || fail "Missing data.merchant.id or upgraded data.token"
pass "Merchant created (merchantId=${MERCHANT_ID}) with auto role upgrade -> MERCHANT JWT issued"
info "Webhook configured -> ${WEBHOOK_URL}/webhook/orders"

# ------------------------------------------------------------------------------
# 3. Create ON_SALE SKU (stock=5, priceFen=19900)
# ------------------------------------------------------------------------------
step 3 "Create ON_SALE SKU (initialStock=5, priceFen=19900)"

http_req POST "${BASE_URL}/api/v1/merchant/skus" \
  '{"title":"GoTrade Mechanical Keyboard","priceFen":19900,"status":"ON_SALE","saleMode":"NORMAL","initialStock":5}' \
  "$MERCHANT_TOKEN"
assert_status 201 "POST /api/v1/merchant/skus"
SKU_ID="$(json_get "$HTTP_BODY" "data.sku.id")"
SKU_STOCK="$(json_get "$HTTP_BODY" "data.inventory.available")"
[[ -n "$SKU_ID" ]] || fail "Missing data.sku.id"
pass "Created SKU #${SKU_ID} (priceFen=19900, status=ON_SALE, available=${SKU_STOCK})"

# ------------------------------------------------------------------------------
# 4. Read SKU twice via GET /api/v1/skus/:id (cacheHit: false -> true)
# ------------------------------------------------------------------------------
step 4 "Cache-aside demonstration: GET /api/v1/skus/${SKU_ID} twice"

http_req GET "${BASE_URL}/api/v1/skus/${SKU_ID}"
assert_status 200 "GET /api/v1/skus/:id (1st read)"
CACHE_HIT_1="$(json_get "$HTTP_BODY" "data.cacheHit")"
assert_eq "$CACHE_HIT_1" "false" "1st SKU read cacheHit"
pass "1st read -> cacheHit=${C_YELLOW}${CACHE_HIT_1}${C_RESET} (MySQL authoritative fetch + Redis populate)"

http_req GET "${BASE_URL}/api/v1/skus/${SKU_ID}"
assert_status 200 "GET /api/v1/skus/:id (2nd read)"
CACHE_HIT_2="$(json_get "$HTTP_BODY" "data.cacheHit")"
assert_eq "$CACHE_HIT_2" "true" "2nd SKU read cacheHit"
pass "2nd read -> cacheHit=${C_GREEN}${CACHE_HIT_2}${C_RESET} (Redis cache-aside hit)"

# ------------------------------------------------------------------------------
# 5. Register buyer -> create order with Idempotency-Key -> replay same key
# ------------------------------------------------------------------------------
step 5 "Register buyer -> create order & replay Idempotency-Key"

http_req POST "${BASE_URL}/api/v1/auth/register" \
  "{\"username\":\"${BUYER_USER}\",\"password\":\"${DEMO_PASS}\"}"
assert_status 201 "Register buyer"

http_req POST "${BASE_URL}/api/v1/auth/login" \
  "{\"username\":\"${BUYER_USER}\",\"password\":\"${DEMO_PASS}\"}"
assert_status 200 "Login buyer"
BUYER_TOKEN="$(json_get "$HTTP_BODY" "data.token")"
[[ -n "$BUYER_TOKEN" ]] || fail "Missing buyer data.token"
pass "Registered & logged in buyer '${BUYER_USER}'"

IDEM_KEY_1="idem-order1-${RUN_ID}"
ORDER_PAYLOAD="{\"skuId\":${SKU_ID},\"quantity\":1,\"expectedUnitPriceFen\":19900}"

http_req POST "${BASE_URL}/api/v1/orders" "$ORDER_PAYLOAD" "$BUYER_TOKEN" "Idempotency-Key: ${IDEM_KEY_1}"
assert_status 201 "POST /api/v1/orders (initial)"
ORDER1_ID="$(json_get "$HTTP_BODY" "data.id")"
ORDER1_NO="$(json_get "$HTTP_BODY" "data.orderNo")"
[[ -n "$ORDER1_ID" && -n "$ORDER1_NO" ]] || fail "Missing data.id or data.orderNo"
pass "Initial order created -> HTTP ${C_GREEN}201${C_RESET}, id=${ORDER1_ID}, orderNo=${ORDER1_NO}"

http_req POST "${BASE_URL}/api/v1/orders" "$ORDER_PAYLOAD" "$BUYER_TOKEN" "Idempotency-Key: ${IDEM_KEY_1}"
assert_status 200 "POST /api/v1/orders (idempotent replay)"
ORDER1_REPLAY_NO="$(json_get "$HTTP_BODY" "data.orderNo")"
assert_eq "$ORDER1_REPLAY_NO" "$ORDER1_NO" "Idempotent replay orderNo"
pass "Idempotent replay   -> HTTP ${C_GREEN}200${C_RESET}, same orderNo=${ORDER1_REPLAY_NO} (no duplicate stock deduction)"

# ------------------------------------------------------------------------------
# 6. Payment -> Demo Complete -> Outbox -> Kafka -> Mock Webhook delivery
# ------------------------------------------------------------------------------
step 6 "Payment completion -> Transactional Outbox -> Kafka -> Mock Webhook"

http_req POST "${BASE_URL}/api/v1/orders/${ORDER1_ID}/payments" "" "$BUYER_TOKEN"
assert_status 201 "POST /api/v1/orders/:id/payments"
PAYMENT1_NO="$(json_get "$HTTP_BODY" "data.paymentNo")"
[[ -n "$PAYMENT1_NO" ]] || fail "Missing data.paymentNo"
pass "Created payment attempt paymentNo=${PAYMENT1_NO}"

http_req POST "${BASE_URL}/api/v1/demo/payments/${PAYMENT1_NO}/complete" \
  '{"succeed":true}' "$BUYER_TOKEN"
assert_status 200 "POST /api/v1/demo/payments/:paymentNo/complete"
ORDER1_STATUS="$(json_get "$HTTP_BODY" "data.orderStatus")"
OUTBOX_EVENT_ID="$(json_get "$HTTP_BODY" "data.outboxEventId")"
assert_eq "$ORDER1_STATUS" "PAID" "Order 1 status after payment"
pass "Payment succeeded -> orderStatus=${C_GREEN}${ORDER1_STATUS}${C_RESET}, outboxEventId=${OUTBOX_EVENT_ID:-<sync>}"

info "Waiting 1s for Outbox Relay -> Kafka -> Webhook Consumer pipeline..."
sleep 1

DELIVERY_SUMMARY=""
for _ in 1 2 3 4 5; do
  http_req GET "${BASE_URL}/api/v1/merchant/webhook-deliveries?limit=10" "" "$MERCHANT_TOKEN"
  assert_status 200 "GET /api/v1/merchant/webhook-deliveries"
  DELIVERY_SUMMARY="$(find_delivery_summary "$HTTP_BODY" "$ORDER1_ID")"
  if [[ "$DELIVERY_SUMMARY" == SUCCEEDED\|* ]]; then
    break
  fi
  sleep 1
done

[[ -n "$DELIVERY_SUMMARY" ]] || fail "No webhook delivery found for orderId=${ORDER1_ID} | body: ${HTTP_BODY}"
IFS='|' read -r DELIV_STATUS DELIV_EVENT DELIV_HTTP DELIV_ATTEMPTS <<< "$DELIVERY_SUMMARY"
assert_eq "$DELIV_STATUS" "SUCCEEDED" "Webhook delivery status"
pass "Merchant webhook-deliveries -> status=${C_GREEN}${DELIV_STATUS}${C_RESET}, http=${DELIV_HTTP}, attempts=${DELIV_ATTEMPTS}, eventId=${DELIV_EVENT}"

http_req GET "${WEBHOOK_URL}/admin/stats"
assert_status 200 "GET mockwebhook /admin/stats"
AFTER_ACCEPTED="$(json_get "$HTTP_BODY" "acceptedCount")"
UNIQUE_EVENTS="$(json_get "$HTTP_BODY" "uniqueEventCount")"
TOTAL_REQS="$(json_get "$HTTP_BODY" "totalRequests")"
if (( AFTER_ACCEPTED <= BASELINE_ACCEPTED )); then
  fail "Mock Webhook acceptedCount did not increase (before=${BASELINE_ACCEPTED}, after=${AFTER_ACCEPTED})"
fi
pass "Mock Webhook /admin/stats  -> acceptedCount=${C_GREEN}${AFTER_ACCEPTED}${C_RESET} (+$((AFTER_ACCEPTED - BASELINE_ACCEPTED))), uniqueEvents=${UNIQUE_EVENTS}, totalRequests=${TOTAL_REQS}"

# ------------------------------------------------------------------------------
# 7. Late-payment compensation: Order 2 -> Create payment -> Cancel -> Late callback -> Refund
# ------------------------------------------------------------------------------
step 7 "Late payment on canceled order -> automatic LATE_PAYMENT refund compensation"

IDEM_KEY_2="idem-order2-${RUN_ID}"
http_req POST "${BASE_URL}/api/v1/orders" "$ORDER_PAYLOAD" "$BUYER_TOKEN" "Idempotency-Key: ${IDEM_KEY_2}"
assert_status 201 "POST /api/v1/orders (order 2)"
ORDER2_ID="$(json_get "$HTTP_BODY" "data.id")"
ORDER2_NO="$(json_get "$HTTP_BODY" "data.orderNo")"
pass "Created 2nd order -> id=${ORDER2_ID}, orderNo=${ORDER2_NO}"

http_req POST "${BASE_URL}/api/v1/orders/${ORDER2_ID}/payments" "" "$BUYER_TOKEN"
assert_status 201 "POST /api/v1/orders/:id/payments (order 2)"
PAYMENT2_NO="$(json_get "$HTTP_BODY" "data.paymentNo")"
pass "Initiated payment paymentNo=${PAYMENT2_NO} (user opened checkout before canceling)"

http_req POST "${BASE_URL}/api/v1/orders/${ORDER2_ID}/cancel" "" "$BUYER_TOKEN"
assert_status 200 "POST /api/v1/orders/:id/cancel"
ORDER2_CANCEL_STATUS="$(json_get "$HTTP_BODY" "data.status")"
assert_eq "$ORDER2_CANCEL_STATUS" "CANCELED" "Order 2 status after cancel"
pass "Canceled 2nd order -> status=${C_YELLOW}${ORDER2_CANCEL_STATUS}${C_RESET} (reserved stock released)"

http_req POST "${BASE_URL}/api/v1/demo/payments/${PAYMENT2_NO}/complete" \
  '{"succeed":true}' "$BUYER_TOKEN"
assert_status 200 "Late payment callback on canceled order"
LATE_ORDER_STATUS="$(json_get "$HTTP_BODY" "data.orderStatus")"
assert_eq "$LATE_ORDER_STATUS" "CANCELED" "Order 2 remains CANCELED on late payment"
pass "Late payment callback arrived -> order stayed ${C_YELLOW}${LATE_ORDER_STATUS}${C_RESET} (never resurrected to PAID)"

http_req GET "${BASE_URL}/api/v1/orders/${ORDER2_ID}/refund" "" "$BUYER_TOKEN"
assert_status 200 "GET /api/v1/orders/:id/refund"
REFUND_NO="$(json_get "$HTTP_BODY" "data.refundNo")"
REFUND_REASON="$(json_get "$HTTP_BODY" "data.reason")"
REFUND_STATUS="$(json_get "$HTTP_BODY" "data.status")"
REFUND_AMOUNT="$(json_get "$HTTP_BODY" "data.amountFen")"
assert_eq "$REFUND_REASON" "LATE_PAYMENT" "Refund reason"
pass "Verified GET /api/v1/orders/${ORDER2_ID}/refund -> refundNo=${REFUND_NO}, reason=${C_GREEN}${REFUND_REASON}${C_RESET}, status=${REFUND_STATUS}, amountFen=${REFUND_AMOUNT}"

echo ""
echo "${C_BOLD}${C_GREEN}================================================================${C_RESET}"
echo "${C_BOLD}${C_GREEN}  ALL 7 E2E CHECKS PASSED!${C_RESET}"
echo "${C_BOLD}${C_GREEN}================================================================${C_RESET}"

package qa

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/jmoiron/sqlx"

	"gotrade/internal/auth"
	"gotrade/internal/config"
	"gotrade/internal/merchant"
	"gotrade/internal/order"
	"gotrade/internal/payment"
	"gotrade/internal/product"
	"gotrade/internal/store"
)

func buildQARouter(db *sqlx.DB, cfg config.Config) *gin.Engine {
	r := gin.New()
	authSvc := auth.NewService(db, cfg)
	merchantSvc := merchant.NewService(db, authSvc, cfg.DefaultMockWebhookURL)
	productSvc := product.NewService(db, merchantSvc, nil, nil)
	payH := payment.NewHandler(payment.NewService(db, cfg), cfg, auth.GetUserID)
	merchantH := merchant.NewHandler(merchantSvc)
	productH := product.NewHandler(productSvc)

	v1 := r.Group("/api/v1")
	auth.NewHandler(authSvc).RegisterRoutes(v1)
	productH.RegisterPublicRoutes(v1)
	payH.RegisterInternalRoutes(v1)

	authed := v1.Group("", authSvc.AuthMiddleware())
	merchantH.RegisterAuthenticatedRoutes(authed)
	order.NewHandler(order.NewService(db, cfg), auth.GetUserID).RegisterRoutes(authed, nil)
	payH.RegisterAuthenticatedRoutes(authed)
	payH.RegisterDemoRoutes(authed)

	mGrp := authed.Group("", authSvc.RequireMerchant())
	merchantH.RegisterMerchantRoutes(mGrp)
	productH.RegisterMerchantRoutes(mGrp)
	return r
}

func doReq(r *gin.Engine, method, path, tok, body string, hdrs map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	for k, v := range hdrs {
		req.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

func regAndLogin(t *testing.T, r *gin.Engine, user string) string {
	t.Helper()
	b := fmt.Sprintf(`{"username":%q,"password":"Password123!"}`, user)
	if w := doReq(r, http.MethodPost, "/api/v1/auth/register", "", b, nil); w.Code != http.StatusCreated {
		t.Fatalf("register %s: %d %s", user, w.Code, w.Body.String())
	}
	w := doReq(r, http.MethodPost, "/api/v1/auth/login", "", b, nil)
	var env struct{ Data struct{ Token string `json:"token"` } `json:"data"` }
	if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil || w.Code != http.StatusOK || env.Data.Token == "" {
		t.Fatalf("login %s: %d %s", user, w.Code, w.Body.String())
	}
	return env.Data.Token
}

func TestSecurity_BOLA_And_AuthBypass(t *testing.T) {
	gin.SetMode(gin.TestMode)
	cfg := config.Load()
	cfg.AppEnv = "test"
	db, err := store.NewMySQL(cfg.MySQLDSN)
	if err != nil {
		t.Fatalf("mysql connect: %v", err)
	}
	defer db.Close()

	r := buildQARouter(db, cfg)
	sfx := time.Now().UnixNano() % 1_000_000_000
	buyerATok, buyerBTok := regAndLogin(t, r, fmt.Sprintf("qaba_%d", sfx)), regAndLogin(t, r, fmt.Sprintf("qabb_%d", sfx))
	merchATok, merchBTok := regAndLogin(t, r, fmt.Sprintf("qama_%d", sfx)), regAndLogin(t, r, fmt.Sprintf("qamb_%d", sfx))
	mkMerchant := func(tok, name string) string {
		w := doReq(r, http.MethodPost, "/api/v1/merchants", tok, fmt.Sprintf(`{"name":%q,"webhookUrl":"http://127.0.0.1:8089/webhook/orders"}`, name), nil)
		var env struct{ Data struct{ Token string `json:"token"` } `json:"data"` }
		if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil || w.Code != http.StatusCreated {
			t.Fatalf("create merchant %s: %d %s", name, w.Code, w.Body.String())
		}
		return env.Data.Token
	}
	merchATok, merchBTok = mkMerchant(merchATok, fmt.Sprintf("ShopA_%d", sfx)), mkMerchant(merchBTok, fmt.Sprintf("ShopB_%d", sfx))

	w := doReq(r, http.MethodPost, "/api/v1/merchant/skus", merchBTok, `{"title":"SKU-B","priceFen":1000,"status":"ON_SALE","saleMode":"NORMAL","initialStock":10}`, nil)
	var skuEnv struct{ Data struct{ SKU struct{ ID uint64 `json:"id"` } `json:"sku"` } `json:"data"` }
	if err := json.Unmarshal(w.Body.Bytes(), &skuEnv); err != nil || w.Code != http.StatusCreated || skuEnv.Data.SKU.ID == 0 {
		t.Fatalf("create sku: %d %s", w.Code, w.Body.String())
	}
	bSkuID := skuEnv.Data.SKU.ID

	w = doReq(r, http.MethodPost, "/api/v1/orders", buyerBTok, fmt.Sprintf(`{"skuId":%d,"quantity":1,"expectedUnitPriceFen":1000}`, bSkuID), map[string]string{"Idempotency-Key": fmt.Sprintf("qa-idem-%d", sfx)})
	var ordEnv struct{ Data struct{ ID uint64 `json:"id"` } `json:"data"` }
	if err := json.Unmarshal(w.Body.Bytes(), &ordEnv); err != nil || w.Code != http.StatusCreated || ordEnv.Data.ID == 0 {
		t.Fatalf("create order: %d %s", w.Code, w.Body.String())
	}
	bOrderID := ordEnv.Data.ID

	w = doReq(r, http.MethodPost, fmt.Sprintf("/api/v1/orders/%d/payments", bOrderID), buyerBTok, `{}`, nil)
	var payEnv struct{ Data struct{ PaymentNo string `json:"paymentNo"` } `json:"data"` }
	if err := json.Unmarshal(w.Body.Bytes(), &payEnv); err != nil || (w.Code != http.StatusCreated && w.Code != http.StatusOK) || payEnv.Data.PaymentNo == "" {
		t.Fatalf("create payment: %d %s", w.Code, w.Body.String())
	}
	bPayNo := payEnv.Data.PaymentNo

	bolaCases := []struct{ name, method, path, tok, body string }{
		{"BuyerA GET order", http.MethodGet, fmt.Sprintf("/api/v1/orders/%d", bOrderID), buyerATok, ""},
		{"BuyerA cancel order", http.MethodPost, fmt.Sprintf("/api/v1/orders/%d/cancel", bOrderID), buyerATok, ""},
		{"BuyerA create payment", http.MethodPost, fmt.Sprintf("/api/v1/orders/%d/payments", bOrderID), buyerATok, `{}`},
		{"BuyerA get payment", http.MethodGet, fmt.Sprintf("/api/v1/orders/%d/payment", bOrderID), buyerATok, ""},
		{"BuyerA get refund", http.MethodGet, fmt.Sprintf("/api/v1/orders/%d/refund", bOrderID), buyerATok, ""},
		{"BuyerA demo complete payment", http.MethodPost, fmt.Sprintf("/api/v1/demo/payments/%s/complete", bPayNo), buyerATok, `{"succeed":true}`},
		{"MerchantA patch SKU", http.MethodPatch, fmt.Sprintf("/api/v1/merchant/skus/%d", bSkuID), merchATok, `{"title":"hijacked"}`},
		{"MerchantA stock adjust", http.MethodPost, fmt.Sprintf("/api/v1/merchant/skus/%d/stock-adjustments", bSkuID), merchATok, `{"delta":-1}`},
	}
	for _, tc := range bolaCases {
		if resp := doReq(r, tc.method, tc.path, tc.tok, tc.body, nil); resp.Code != http.StatusForbidden && resp.Code != http.StatusNotFound {
			t.Errorf("BOLA %s: expected 403/404, got %d body=%s", tc.name, resp.Code, resp.Body.String())
		}
	}

	enc := base64.RawURLEncoding.EncodeToString
	payload := enc([]byte(`{"user_id":1,"role":"MERCHANT","exp":9999999999}`))
	algNone := enc([]byte(`{"alg":"none","typ":"JWT"}`)) + "." + payload + "."
	hsHdr := enc([]byte(`{"alg":"HS256","typ":"JWT"}`))
	mac := hmac.New(sha256.New, []byte("wrong-secret"))
	mac.Write([]byte(hsHdr + "." + payload))
	wrongSig := hsHdr + "." + payload + "." + enc(mac.Sum(nil))
	for name, tok := range map[string]string{"alg:none": algNone, "wrong-secret": wrongSig} {
		if resp := doReq(r, http.MethodGet, "/api/v1/orders", tok, "", nil); resp.Code != http.StatusUnauthorized {
			t.Errorf("JWT %s: expected 401, got %d", name, resp.Code)
		}
	}
	if resp := doReq(r, http.MethodPost, "/api/v1/internal/payment-callbacks", "", `{"paymentNo":"P1","status":"SUCCEEDED"}`, nil); resp.Code != http.StatusUnauthorized {
		t.Errorf("missing X-Payment-Signature: expected 401, got %d body=%s", resp.Code, resp.Body.String())
	}

	prodCfg := cfg
	prodCfg.AppEnv = "prod"
	if resp := doReq(buildQARouter(db, prodCfg), http.MethodPost, fmt.Sprintf("/api/v1/demo/payments/%s/complete", bPayNo), buyerBTok, `{"succeed":true}`, nil); resp.Code != http.StatusNotFound {
		t.Errorf("APP_ENV=prod demo complete: expected 404, got %d", resp.Code)
	}
	if resp := doReq(r, http.MethodPost, "/api/v1/merchants", buyerATok, `{"name":"BadShop","webhookUrl":"file:///etc/passwd"}`, nil); resp.Code != http.StatusBadRequest {
		t.Errorf("POST /merchants file:// webhookUrl: expected 400, got %d body=%s", resp.Code, resp.Body.String())
	}
	if resp := doReq(r, http.MethodPatch, "/api/v1/merchant/webhook", merchATok, `{"webhookUrl":"file:///etc/passwd"}`, nil); resp.Code != http.StatusBadRequest {
		t.Errorf("PATCH /merchant/webhook file:// webhookUrl: expected 400, got %d body=%s", resp.Code, resp.Body.String())
	}
}

func FuzzComputeRequestHashAndHMAC(f *testing.F) {
	f.Add(uint64(1), 1, int64(100), "secret", []byte(`{"ok":true}`), "")
	f.Add(uint64(0), 0, int64(0), "", []byte{}, "deadbeef")
	f.Add(^uint64(0), -1, int64(-999), "k", bytes.Repeat([]byte{0xff}, 64), "sha256=00")
	f.Fuzz(func(t *testing.T, skuID uint64, qty int, price int64, secret string, body []byte, sig string) {
		h := order.ComputeRequestHash(skuID, qty, price)
		if len(h) != 64 || h != order.ComputeRequestHash(skuID, qty, price) {
			t.Fatalf("invalid or nondeterministic hash: %q", h)
		}
		if order.ComputeRequestHash(skuID+1, qty, price) == h || order.ComputeRequestHash(skuID, qty+1, price) == h || order.ComputeRequestHash(skuID, qty, price+1) == h {
			t.Fatalf("hash collision for (%d,%d,%d)", skuID, qty, price)
		}
		_ = payment.VerifySignature(secret, body, sig)
		if strings.TrimSpace(secret) != "" {
			if !payment.VerifySignature(secret, body, payment.SignPayload(secret, body)) {
				t.Fatalf("valid HMAC rejected")
			}
			if payment.VerifySignature(secret, body, "invalid-sig") {
				t.Fatalf("invalid HMAC accepted")
			}
		}
	})
}

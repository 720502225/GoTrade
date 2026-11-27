package qa

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"gotrade/internal/config"
	"gotrade/internal/httpx"
	"gotrade/internal/model"
	"gotrade/internal/payment"
	"gotrade/internal/ratelimit"
)

func TestRegression_OversizedBody413_And_Sanitized500(t *testing.T) {
	gin.SetMode(gin.TestMode)

	cfg := config.Config{
		RateLimitEnabled:       true,
		RateLimitUserRPS:       10,
		RateLimitActivityRPS:   100,
		RateLimitWindowSec:     1,
		RateLimitFallbackLocal: 100,
	}
	limiter := ratelimit.NewLimiter(nil, cfg)

	downstreamCalled := false
	r := gin.New()
	r.POST("/api/v1/orders",
		limiter.OrderRateLimitMiddleware(func(*gin.Context) uint64 { return 1 }),
		func(c *gin.Context) {
			downstreamCalled = true
			c.Status(http.StatusCreated)
		},
	)
	r.GET("/api/v1/regression/boom", func(c *gin.Context) {
		httpx.Error(c, errors.New("Error 1064: secret_sql_table syntax error"))
	})

	prefix, suffix := `{"skuId":1,"pad":"`, `"}`
	oversized := prefix + strings.Repeat("x", (70<<10)-len(prefix)-len(suffix)) + suffix
	req413 := httptest.NewRequest(http.MethodPost, "/api/v1/orders", strings.NewReader(oversized))
	req413.Header.Set("Content-Type", "application/json")
	w413 := httptest.NewRecorder()
	r.ServeHTTP(w413, req413)

	var env413 httpx.Envelope
	if err := json.Unmarshal(w413.Body.Bytes(), &env413); err != nil {
		t.Fatalf("unmarshal 413 response: %v (body=%s)", err, w413.Body.String())
	}
	if w413.Code != http.StatusRequestEntityTooLarge || env413.Code != "PAYLOAD_TOO_LARGE" || downstreamCalled {
		t.Fatalf("want 413 PAYLOAD_TOO_LARGE without downstream call, got status=%d env=%+v downstream=%v", w413.Code, env413, downstreamCalled)
	}

	req500 := httptest.NewRequest(http.MethodGet, "/api/v1/regression/boom", nil)
	w500 := httptest.NewRecorder()
	r.ServeHTTP(w500, req500)

	var env500 httpx.Envelope
	if err := json.Unmarshal(w500.Body.Bytes(), &env500); err != nil {
		t.Fatalf("unmarshal 500 response: %v (body=%s)", err, w500.Body.String())
	}
	if w500.Code != http.StatusInternalServerError || env500.Message != "internal server error" || strings.Contains(w500.Body.String(), "secret_sql_table") {
		t.Fatalf("want sanitized 500 without leak, got status=%d body=%s", w500.Code, w500.Body.String())
	}
}

func TestRegression_PaymentStrictGatewayTradeNo_And_SiblingClosure(t *testing.T) {
	ctx := context.Background()
	db, ordSvc, paySvc, buyerID := qa2Setup(t, 0)
	skuID := qa2SeedSKU(t, db, 1500, 5, model.SKUStatusOnSale, model.SaleModeNormal, nil, nil)
	ts := time.Now().UnixNano()
	ord := qa2Order(t, ordSvc, buyerID, skuID, 1500, fmt.Sprintf("reg-ord-%d", ts))
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM outbox_event WHERE aggregate_type = ? AND aggregate_id = ?`, model.AggregateTypeOrder, ord.ID)
	})

	p1, err := paySvc.CreatePayment(ctx, buyerID, ord.ID)
	if err != nil {
		t.Fatalf("create attempt 1: %v", err)
	}
	if _, err := paySvc.HandleCallback(ctx, payment.CallbackRequest{
		PaymentNo: p1.PaymentNo, GatewayTradeNo: "", AmountFen: 1500, Status: model.PaymentStatusSucceeded,
	}); !errors.Is(err, model.ErrBadRequest) {
		t.Fatalf("SUCCEEDED with empty gatewayTradeNo want ErrBadRequest, got %v", err)
	}

	gw1, gwMismatch, gwTampered := fmt.Sprintf("gw1-%d", ts), fmt.Sprintf("gw1-mismatch-%d", ts), fmt.Sprintf("gw1-tampered-%d", ts)
	if _, err := paySvc.HandleCallback(ctx, payment.CallbackRequest{
		PaymentNo: p1.PaymentNo, GatewayTradeNo: gw1, AmountFen: 1500, Status: model.PaymentStatusFailed,
	}); err != nil {
		t.Fatalf("fail attempt 1: %v", err)
	}

	p2, err := paySvc.CreatePayment(ctx, buyerID, ord.ID)
	if err != nil || p2.PaymentNo == p1.PaymentNo || p2.Status != model.PaymentStatusPaying {
		t.Fatalf("create attempt 2 want distinct PAYING record, got p2=%+v err=%v", p2, err)
	}

	// Conflicting gatewayTradeNo on the same payment attempt must be rejected with ErrConflict.
	if _, err := paySvc.HandleCallback(ctx, payment.CallbackRequest{
		PaymentNo: p1.PaymentNo, GatewayTradeNo: gwMismatch, AmountFen: 1500, Status: model.PaymentStatusSucceeded,
	}); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("succeed attempt 1 with mismatched gatewayTradeNo want ErrConflict, got %v", err)
	}

	if res, err := paySvc.HandleCallback(ctx, payment.CallbackRequest{
		PaymentNo: p1.PaymentNo, GatewayTradeNo: gw1, AmountFen: 1500, Status: model.PaymentStatusSucceeded,
	}); err != nil || res.OrderStatus != model.OrderStatusPaid {
		t.Fatalf("succeed attempt 1 want OrderStatus=PAID, got res=%+v err=%v", res, err)
	}

	if gotOrd, err := ordSvc.GetOrder(ctx, buyerID, ord.ID); err != nil || gotOrd.Status != model.OrderStatusPaid {
		t.Fatalf("order status want PAID, got ord=%+v err=%v", gotOrd, err)
	}
	var p2Status string
	if err := db.Get(&p2Status, `SELECT status FROM payment_record WHERE id = ?`, p2.ID); err != nil || p2Status != model.PaymentStatusClosed {
		t.Fatalf("attempt 2 status want CLOSED (not dangling PAYING), got %q err=%v", p2Status, err)
	}
	if _, err := paySvc.HandleCallback(ctx, payment.CallbackRequest{
		PaymentNo: p1.PaymentNo, GatewayTradeNo: gwTampered, AmountFen: 1500, Status: model.PaymentStatusSucceeded,
	}); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("replay attempt 1 with tampered gatewayTradeNo want ErrConflict, got %v", err)
	}
}

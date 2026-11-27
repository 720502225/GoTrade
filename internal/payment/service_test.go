package payment

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"

	"gotrade/internal/config"
	"gotrade/internal/model"
)

func TestSignPayloadAndVerifySignature(t *testing.T) {
	secret := "gotrade-test-hmac-secret"
	body := []byte(`{"paymentNo":"PAY20261124053000abcdef0123456789","gatewayTradeNo":"GW-1","amountFen":19900,"status":"SUCCEEDED"}`)

	sig := SignPayload(secret, body)
	if len(sig) != 64 {
		t.Fatalf("expected 64-char hex HMAC-SHA256 digest, got len=%d (%q)", len(sig), sig)
	}
	if _, err := hex.DecodeString(sig); err != nil {
		t.Fatalf("expected valid hex signature, got err=%v", err)
	}
	if sig != SignPayload(secret, body) {
		t.Fatalf("expected deterministic signature")
	}

	tests := []struct {
		name   string
		secret string
		body   []byte
		sig    string
		want   bool
	}{
		{
			name:   "valid exact signature",
			secret: secret,
			body:   body,
			sig:    sig,
			want:   true,
		},
		{
			name:   "valid uppercase hex signature with surrounding whitespace",
			secret: secret,
			body:   body,
			sig:    "  " + strings.ToUpper(sig) + "  ",
			want:   true,
		},
		{
			name:   "valid empty body signature",
			secret: secret,
			body:   []byte{},
			sig:    SignPayload(secret, []byte{}),
			want:   true,
		},
		{
			name:   "tampered body rejected",
			secret: secret,
			body:   []byte(`{"paymentNo":"PAY20261124053000abcdef0123456789","gatewayTradeNo":"GW-1","amountFen":1,"status":"SUCCEEDED"}`),
			sig:    sig,
			want:   false,
		},
		{
			name:   "wrong secret rejected",
			secret: "wrong-secret",
			body:   body,
			sig:    sig,
			want:   false,
		},
		{
			name:   "empty signature rejected",
			secret: secret,
			body:   body,
			sig:    "",
			want:   false,
		},
		{
			name:   "whitespace signature rejected",
			secret: secret,
			body:   body,
			sig:    "   ",
			want:   false,
		},
		{
			name:   "non-hex signature rejected",
			secret: secret,
			body:   body,
			sig:    "not-valid-hex!",
			want:   false,
		},
		{
			name:   "truncated signature rejected",
			secret: secret,
			body:   body,
			sig:    sig[:32],
			want:   false,
		},
		{
			name:   "altered single character rejected",
			secret: secret,
			body:   body,
			sig:    flipFirstHexChar(sig),
			want:   false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := VerifySignature(tc.secret, tc.body, tc.sig); got != tc.want {
				t.Fatalf("VerifySignature() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestServiceInputValidationGuards(t *testing.T) {
	svc := NewService(nil, config.Config{})
	ctx := context.Background()

	if _, err := svc.CreatePayment(ctx, 0, 1); !errors.Is(err, model.ErrUnauthorized) {
		t.Fatalf("CreatePayment(userID=0) err = %v, want ErrUnauthorized", err)
	}
	if _, err := svc.CreatePayment(ctx, 1, 0); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("CreatePayment(orderID=0) err = %v, want ErrNotFound", err)
	}
	if _, err := svc.GetLatestPayment(ctx, 0, 1); !errors.Is(err, model.ErrUnauthorized) {
		t.Fatalf("GetLatestPayment(userID=0) err = %v, want ErrUnauthorized", err)
	}
	if _, err := svc.GetOrderRefund(ctx, 0, 1); !errors.Is(err, model.ErrUnauthorized) {
		t.Fatalf("GetOrderRefund(userID=0) err = %v, want ErrUnauthorized", err)
	}
	if _, err := svc.HandleCallback(ctx, CallbackRequest{AmountFen: 100, Status: model.PaymentStatusSucceeded, GatewayTradeNo: "GW-1"}); !errors.Is(err, model.ErrBadRequest) {
		t.Fatalf("HandleCallback(empty paymentNo) err = %v, want ErrBadRequest", err)
	}
	if _, err := svc.HandleCallback(ctx, CallbackRequest{PaymentNo: "PAY1", AmountFen: 0, Status: model.PaymentStatusSucceeded, GatewayTradeNo: "GW-1"}); !errors.Is(err, model.ErrBadRequest) {
		t.Fatalf("HandleCallback(amountFen=0) err = %v, want ErrBadRequest", err)
	}
	if _, err := svc.HandleCallback(ctx, CallbackRequest{PaymentNo: "PAY1", AmountFen: 100, Status: "UNKNOWN", GatewayTradeNo: "GW-1"}); !errors.Is(err, model.ErrBadRequest) {
		t.Fatalf("HandleCallback(invalid status) err = %v, want ErrBadRequest", err)
	}
	if _, err := svc.HandleCallback(ctx, CallbackRequest{PaymentNo: "PAY1", AmountFen: 100, Status: model.PaymentStatusSucceeded, GatewayTradeNo: ""}); !errors.Is(err, model.ErrBadRequest) {
		t.Fatalf("HandleCallback(SUCCEEDED with empty gatewayTradeNo) err = %v, want ErrBadRequest", err)
	}
	if _, err := svc.HandleCallback(ctx, CallbackRequest{PaymentNo: "PAY1", AmountFen: 100, Status: model.PaymentStatusSucceeded, GatewayTradeNo: "   "}); !errors.Is(err, model.ErrBadRequest) {
		t.Fatalf("HandleCallback(SUCCEEDED with blank gatewayTradeNo) err = %v, want ErrBadRequest", err)
	}
	if _, err := normalizeCallbackRequest(CallbackRequest{PaymentNo: "PAY1", AmountFen: 100, Status: model.PaymentStatusFailed, GatewayTradeNo: ""}); err != nil {
		t.Fatalf("normalizeCallbackRequest(FAILED with empty gatewayTradeNo) unexpected err = %v", err)
	}
	if _, err := normalizeCallbackRequest(CallbackRequest{PaymentNo: "PAY1", AmountFen: 100, Status: model.PaymentStatusSucceeded, GatewayTradeNo: "GW-1"}); err != nil {
		t.Fatalf("normalizeCallbackRequest(SUCCEEDED with gatewayTradeNo) unexpected err = %v", err)
	}
	if _, err := svc.DemoCompletePayment(ctx, 0, "PAY1", true); !errors.Is(err, model.ErrUnauthorized) {
		t.Fatalf("DemoCompletePayment(userID=0) err = %v, want ErrUnauthorized", err)
	}
	if _, err := svc.DemoCompletePayment(ctx, 7, "   ", true); !errors.Is(err, model.ErrBadRequest) {
		t.Fatalf("DemoCompletePayment(empty paymentNo) err = %v, want ErrBadRequest", err)
	}
}

func TestHandlerCallbackSignatureAndDemoEnvGating(t *testing.T) {
	gin.SetMode(gin.TestMode)

	cfg := config.Config{
		AppEnv:            "prod",
		PaymentHMACSecret: "callback-secret",
	}
	svc := NewService(nil, cfg)
	h := NewHandler(svc, cfg, func(*gin.Context) uint64 { return 7 })

	r := gin.New()
	v1 := r.Group("/api/v1")
	h.RegisterInternalRoutes(v1)
	h.RegisterAuthenticatedRoutes(v1)
	h.RegisterDemoRoutes(v1)

	body := `{"paymentNo":"PAY1","gatewayTradeNo":"GW1","amountFen":100,"status":"SUCCEEDED"}`

	// Invalid signature must return 401.
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/internal/payment-callbacks", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(paymentSignatureHeader, "deadbeef")
	r.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on invalid signature, got %d body=%s", w.Code, w.Body.String())
	}

	// Missing signature must return 401.
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/v1/internal/payment-callbacks", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on missing signature, got %d body=%s", w.Code, w.Body.String())
	}

	// Valid signature with invalid JSON must return 400 (signature check passed).
	badJSON := `{"paymentNo":`
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/v1/internal/payment-callbacks", strings.NewReader(badJSON))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(paymentSignatureHeader, SignPayload(cfg.PaymentHMACSecret, []byte(badJSON)))
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on valid signature with malformed JSON, got %d body=%s", w.Code, w.Body.String())
	}

	// Demo routes must NOT be registered in prod.
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/v1/demo/payments/PAY1/complete", nil)
	r.ServeHTTP(w, req)
	if w.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for demo route in prod env, got %d", w.Code)
	}
}

func flipFirstHexChar(s string) string {
	if s == "" {
		return "0"
	}
	if s[0] == 'a' {
		return "b" + s[1:]
	}
	return "a" + s[1:]
}

func TestHTTPClientBlocksRedirects(t *testing.T) {
	targetHit := false
	targetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHit = true
		w.WriteHeader(http.StatusOK)
	}))
	defer targetSrv.Close()

	redirectSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, targetSrv.URL, http.StatusFound)
	}))
	defer redirectSrv.Close()

	svc := NewService(nil, config.Config{})
	resp, err := svc.httpClient.Get(redirectSrv.URL)
	if err != nil {
		t.Fatalf("expected 302 response without error, got err=%v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusFound {
		t.Fatalf("expected status 302 Found, got %d", resp.StatusCode)
	}
	if targetHit {
		t.Fatalf("httpClient followed redirect to target server; expected redirects to be blocked")
	}
}

type paymentStubStep struct {
	query func(query string, args []driver.NamedValue) (driver.Rows, error)
	exec  func(query string, args []driver.NamedValue) (driver.Result, error)
}

type paymentStubConnector struct {
	mu    sync.Mutex
	query func(query string, args []driver.NamedValue) (driver.Rows, error)
	exec  func(query string, args []driver.NamedValue) (driver.Result, error)
}

func (c *paymentStubConnector) Connect(context.Context) (driver.Conn, error) {
	return &paymentStubConn{connector: c}, nil
}

func (c *paymentStubConnector) Driver() driver.Driver { return paymentStubDriver{} }

type paymentStubDriver struct{}

func (paymentStubDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("unused")
}

type paymentStubConn struct {
	connector *paymentStubConnector
}

func (c *paymentStubConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (c *paymentStubConn) Close() error                        { return nil }
func (c *paymentStubConn) Begin() (driver.Tx, error)           { return &paymentStubTx{}, nil }
func (c *paymentStubConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return &paymentStubTx{}, nil
}

func (c *paymentStubConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.connector.mu.Lock()
	fn := c.connector.query
	c.connector.mu.Unlock()
	if fn == nil {
		return nil, errors.New("unexpected query: " + query)
	}
	return fn(query, args)
}

func (c *paymentStubConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.connector.mu.Lock()
	fn := c.connector.exec
	c.connector.mu.Unlock()
	if fn == nil {
		return nil, errors.New("unexpected exec: " + query)
	}
	return fn(query, args)
}

type paymentStubTx struct{}

func (paymentStubTx) Commit() error   { return nil }
func (paymentStubTx) Rollback() error { return nil }

type paymentStubRows struct {
	cols []string
	rows [][]driver.Value
	idx  int
}

func (r *paymentStubRows) Columns() []string { return r.cols }
func (r *paymentStubRows) Close() error      { return nil }
func (r *paymentStubRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.idx])
	r.idx++
	return nil
}

func newPaymentStubDB(t *testing.T, s paymentStubStep) *sqlx.DB {
	t.Helper()
	conn := &paymentStubConnector{query: s.query, exec: s.exec}
	db := sqlx.NewDb(sql.OpenDB(conn), "mysql")
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func paymentOrderCols() []string {
	return []string{
		"id", "order_no", "user_id", "merchant_id", "sku_id", "sku_title_snapshot",
		"unit_price_fen", "quantity", "total_amount_fen", "status", "idempotency_key",
		"request_hash", "expires_at", "paid_at", "canceled_at", "cancel_reason",
		"created_at", "updated_at",
	}
}

func paymentOrderRow(orderID uint64, status string, totalAmountFen int64) []driver.Value {
	now := time.Now().UTC()
	return []driver.Value{
		int64(orderID), "GT20261124000001", int64(7), int64(3), int64(11), "Test SKU",
		totalAmountFen, int64(1), totalAmountFen, status, "idem-1",
		strings.Repeat("a", 64), now.Add(15 * time.Minute), nil, nil, nil,
		now, now,
	}
}

func paymentRecordCols() []string {
	return []string{
		"id", "order_id", "payment_no", "amount_fen", "status",
		"gateway_trade_no", "succeeded_at", "created_at", "updated_at",
	}
}

func paymentRecordRow(id, orderID uint64, paymentNo string, amountFen int64, status string, gwTradeNo any) []driver.Value {
	now := time.Now().UTC()
	return []driver.Value{
		int64(id), int64(orderID), paymentNo, amountFen, status,
		gwTradeNo, nil, now, now,
	}
}

func TestDemoCompletePaymentOwnershipCheck(t *testing.T) {
	gin.SetMode(gin.TestMode)

	var seenQuery string
	var seenArgs []driver.NamedValue
	db := newPaymentStubDB(t, paymentStubStep{
		query: func(query string, args []driver.NamedValue) (driver.Rows, error) {
			seenQuery = query
			seenArgs = append([]driver.NamedValue(nil), args...)
			// Simulate payment owned by a different user (no row returned).
			return &paymentStubRows{cols: paymentRecordCols()}, nil
		},
	})

	cfg := config.Config{AppEnv: "dev"}
	svc := NewService(db, cfg)

	_, err := svc.DemoCompletePayment(context.Background(), 99, "PAY-OTHER-USER", true)
	if !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("DemoCompletePayment(wrong user) err = %v, want ErrNotFound", err)
	}
	if !strings.Contains(seenQuery, "INNER JOIN trade_order") || !strings.Contains(seenQuery, "o.user_id = ?") {
		t.Fatalf("expected ownership join query in DemoCompletePayment, got: %s", seenQuery)
	}
	if len(seenArgs) != 2 || seenArgs[0].Value != "PAY-OTHER-USER" || seenArgs[1].Value != int64(99) {
		t.Fatalf("unexpected ownership query args: %+v", seenArgs)
	}

	// Handler passes h.userID(c): userID=0 returns 401, wrong user returns 404.
	var currentUserID uint64
	h := NewHandler(svc, cfg, func(*gin.Context) uint64 { return currentUserID })
	r := gin.New()
	h.RegisterDemoRoutes(r.Group("/api/v1"))

	currentUserID = 0
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/demo/payments/PAY-OTHER-USER/complete", nil)
	r.ServeHTTP(w, req)
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 when userID=0, got %d body=%s", w.Code, w.Body.String())
	}

	currentUserID = 99
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/v1/demo/payments/PAY-OTHER-USER/complete", nil)
	r.ServeHTTP(w, req)
	if w.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for non-owned payment, got %d body=%s", w.Code, w.Body.String())
	}
}

func TestHandleCallbackHardeningAndSiblingClosure(t *testing.T) {
	ctx := context.Background()

	t.Run("case A closes sibling INIT/PAYING payments", func(t *testing.T) {
		var closedSiblings bool
		var siblingArgs []driver.NamedValue
		db := newPaymentStubDB(t, paymentStubStep{
			query: func(query string, args []driver.NamedValue) (driver.Rows, error) {
				switch {
				case strings.Contains(query, "SELECT order_id FROM payment_record"):
					return &paymentStubRows{cols: []string{"order_id"}, rows: [][]driver.Value{{int64(10)}}}, nil
				case strings.Contains(query, "FROM trade_order WHERE id = ? FOR UPDATE"):
					return &paymentStubRows{cols: paymentOrderCols(), rows: [][]driver.Value{paymentOrderRow(10, model.OrderStatusPendingPayment, 5000)}}, nil
				case strings.Contains(query, "FROM payment_record WHERE payment_no = ? FOR UPDATE"):
					return &paymentStubRows{cols: paymentRecordCols(), rows: [][]driver.Value{paymentRecordRow(20, 10, "PAY-20", 5000, model.PaymentStatusPaying, nil)}}, nil
				default:
					return nil, errors.New("unexpected query: " + query)
				}
			},
			exec: func(query string, args []driver.NamedValue) (driver.Result, error) {
				if strings.Contains(query, "UPDATE payment_record") && strings.Contains(query, "AND id <> ?") {
					closedSiblings = true
					siblingArgs = append([]driver.NamedValue(nil), args...)
				}
				return driver.RowsAffected(1), nil
			},
		})

		svc := NewService(db, config.Config{})
		res, err := svc.HandleCallback(ctx, CallbackRequest{
			PaymentNo:      "PAY-20",
			GatewayTradeNo: "GW-20",
			AmountFen:      5000,
			Status:         model.PaymentStatusSucceeded,
		})
		if err != nil {
			t.Fatalf("HandleCallback unexpected err = %v", err)
		}
		if res.OrderStatus != model.OrderStatusPaid || res.PaymentStatus != model.PaymentStatusSucceeded || res.Idempotent {
			t.Fatalf("unexpected CallbackResult: %+v", res)
		}
		if !closedSiblings {
			t.Fatalf("expected sibling payment_record UPDATE query in Case A")
		}
		if len(siblingArgs) != 5 ||
			siblingArgs[0].Value != model.PaymentStatusClosed ||
			siblingArgs[1].Value != int64(10) ||
			siblingArgs[2].Value != int64(20) ||
			siblingArgs[3].Value != model.PaymentStatusInit ||
			siblingArgs[4].Value != model.PaymentStatusPaying {
			t.Fatalf("unexpected sibling close args: %+v", siblingArgs)
		}
	})

	t.Run("already succeeded payment rejects FAILED callback", func(t *testing.T) {
		db := newPaymentStubDB(t, paymentStubStep{
			query: func(query string, args []driver.NamedValue) (driver.Rows, error) {
				switch {
				case strings.Contains(query, "SELECT order_id FROM payment_record"):
					return &paymentStubRows{cols: []string{"order_id"}, rows: [][]driver.Value{{int64(10)}}}, nil
				case strings.Contains(query, "FROM trade_order WHERE id = ? FOR UPDATE"):
					return &paymentStubRows{cols: paymentOrderCols(), rows: [][]driver.Value{paymentOrderRow(10, model.OrderStatusPaid, 5000)}}, nil
				case strings.Contains(query, "FROM payment_record WHERE payment_no = ? FOR UPDATE"):
					return &paymentStubRows{cols: paymentRecordCols(), rows: [][]driver.Value{paymentRecordRow(20, 10, "PAY-20", 5000, model.PaymentStatusSucceeded, "GW-1")}}, nil
				default:
					return nil, errors.New("unexpected query: " + query)
				}
			},
		})
		svc := NewService(db, config.Config{})
		_, err := svc.HandleCallback(ctx, CallbackRequest{
			PaymentNo:      "PAY-20",
			GatewayTradeNo: "GW-1",
			AmountFen:      5000,
			Status:         model.PaymentStatusFailed,
		})
		if !errors.Is(err, model.ErrConflict) {
			t.Fatalf("expected ErrConflict when applying FAILED to SUCCEEDED payment, got %v", err)
		}
	})

	t.Run("already succeeded payment rejects mismatched gatewayTradeNo", func(t *testing.T) {
		db := newPaymentStubDB(t, paymentStubStep{
			query: func(query string, args []driver.NamedValue) (driver.Rows, error) {
				switch {
				case strings.Contains(query, "SELECT order_id FROM payment_record"):
					return &paymentStubRows{cols: []string{"order_id"}, rows: [][]driver.Value{{int64(10)}}}, nil
				case strings.Contains(query, "FROM trade_order WHERE id = ? FOR UPDATE"):
					return &paymentStubRows{cols: paymentOrderCols(), rows: [][]driver.Value{paymentOrderRow(10, model.OrderStatusPaid, 5000)}}, nil
				case strings.Contains(query, "FROM payment_record WHERE payment_no = ? FOR UPDATE"):
					return &paymentStubRows{cols: paymentRecordCols(), rows: [][]driver.Value{paymentRecordRow(20, 10, "PAY-20", 5000, model.PaymentStatusSucceeded, "GW-1")}}, nil
				default:
					return nil, errors.New("unexpected query: " + query)
				}
			},
		})
		svc := NewService(db, config.Config{})
		_, err := svc.HandleCallback(ctx, CallbackRequest{
			PaymentNo:      "PAY-20",
			GatewayTradeNo: "GW-OTHER",
			AmountFen:      5000,
			Status:         model.PaymentStatusSucceeded,
		})
		if !errors.Is(err, model.ErrConflict) {
			t.Fatalf("expected ErrConflict for mismatched gatewayTradeNo on SUCCEEDED payment, got %v", err)
		}
	})

	t.Run("already succeeded payment allows idempotent replay with matching gatewayTradeNo", func(t *testing.T) {
		db := newPaymentStubDB(t, paymentStubStep{
			query: func(query string, args []driver.NamedValue) (driver.Rows, error) {
				switch {
				case strings.Contains(query, "SELECT order_id FROM payment_record"):
					return &paymentStubRows{cols: []string{"order_id"}, rows: [][]driver.Value{{int64(10)}}}, nil
				case strings.Contains(query, "FROM trade_order WHERE id = ? FOR UPDATE"):
					return &paymentStubRows{cols: paymentOrderCols(), rows: [][]driver.Value{paymentOrderRow(10, model.OrderStatusPaid, 5000)}}, nil
				case strings.Contains(query, "FROM payment_record WHERE payment_no = ? FOR UPDATE"):
					return &paymentStubRows{cols: paymentRecordCols(), rows: [][]driver.Value{paymentRecordRow(20, 10, "PAY-20", 5000, model.PaymentStatusSucceeded, "GW-1")}}, nil
				case strings.Contains(query, "FROM refund_record WHERE payment_record_id = ?"):
					return &paymentStubRows{cols: []string{"id", "order_id", "payment_record_id", "refund_no", "amount_fen", "reason", "status", "finished_at", "created_at", "updated_at"}}, nil
				default:
					return nil, errors.New("unexpected query: " + query)
				}
			},
		})
		svc := NewService(db, config.Config{})
		res, err := svc.HandleCallback(ctx, CallbackRequest{
			PaymentNo:      "PAY-20",
			GatewayTradeNo: "GW-1",
			AmountFen:      5000,
			Status:         model.PaymentStatusSucceeded,
		})
		if err != nil {
			t.Fatalf("expected idempotent replay to succeed, got err=%v", err)
		}
		if !res.Idempotent || res.PaymentStatus != model.PaymentStatusSucceeded || res.OrderStatus != model.OrderStatusPaid {
			t.Fatalf("unexpected idempotent CallbackResult: %+v", res)
		}
	})

	for _, status := range []string{model.PaymentStatusSucceeded, model.PaymentStatusFailed} {
		t.Run("prior gatewayTradeNo cannot be overwritten on "+status, func(t *testing.T) {
			execCalled := false
			db := newPaymentStubDB(t, paymentStubStep{
				query: func(query string, args []driver.NamedValue) (driver.Rows, error) {
					switch {
					case strings.Contains(query, "SELECT order_id FROM payment_record"):
						return &paymentStubRows{cols: []string{"order_id"}, rows: [][]driver.Value{{int64(10)}}}, nil
					case strings.Contains(query, "FROM trade_order WHERE id = ? FOR UPDATE"):
						return &paymentStubRows{cols: paymentOrderCols(), rows: [][]driver.Value{paymentOrderRow(10, model.OrderStatusPendingPayment, 5000)}}, nil
					case strings.Contains(query, "FROM payment_record WHERE payment_no = ? FOR UPDATE"):
						return &paymentStubRows{cols: paymentRecordCols(), rows: [][]driver.Value{paymentRecordRow(20, 10, "PAY-20", 5000, model.PaymentStatusPaying, "GW-PRIOR")}}, nil
					default:
						return nil, errors.New("unexpected query: " + query)
					}
				},
				exec: func(query string, args []driver.NamedValue) (driver.Result, error) {
					execCalled = true
					return driver.RowsAffected(1), nil
				},
			})
			svc := NewService(db, config.Config{})
			_, err := svc.HandleCallback(ctx, CallbackRequest{
				PaymentNo:      "PAY-20",
				GatewayTradeNo: "GW-NEW",
				AmountFen:      5000,
				Status:         status,
			})
			if !errors.Is(err, model.ErrConflict) {
				t.Fatalf("expected ErrConflict when overwriting gatewayTradeNo on %s, got %v", status, err)
			}
			if execCalled {
				t.Fatalf("expected no UPDATE to execute on gatewayTradeNo conflict")
			}
		})

		t.Run("MySQL 1062 on uk_gateway_trade maps to ErrConflict on "+status, func(t *testing.T) {
			db := newPaymentStubDB(t, paymentStubStep{
				query: func(query string, args []driver.NamedValue) (driver.Rows, error) {
					switch {
					case strings.Contains(query, "SELECT order_id FROM payment_record"):
						return &paymentStubRows{cols: []string{"order_id"}, rows: [][]driver.Value{{int64(10)}}}, nil
					case strings.Contains(query, "FROM trade_order WHERE id = ? FOR UPDATE"):
						return &paymentStubRows{cols: paymentOrderCols(), rows: [][]driver.Value{paymentOrderRow(10, model.OrderStatusPendingPayment, 5000)}}, nil
					case strings.Contains(query, "FROM payment_record WHERE payment_no = ? FOR UPDATE"):
						return &paymentStubRows{cols: paymentRecordCols(), rows: [][]driver.Value{paymentRecordRow(20, 10, "PAY-20", 5000, model.PaymentStatusPaying, nil)}}, nil
					default:
						return nil, errors.New("unexpected query: " + query)
					}
				},
				exec: func(query string, args []driver.NamedValue) (driver.Result, error) {
					return nil, &mysql.MySQLError{
						Number:  1062,
						Message: "Duplicate entry 'GW-DUP' for key 'payment_record.uk_gateway_trade'",
					}
				},
			})
			svc := NewService(db, config.Config{})
			_, err := svc.HandleCallback(ctx, CallbackRequest{
				PaymentNo:      "PAY-20",
				GatewayTradeNo: "GW-DUP",
				AmountFen:      5000,
				Status:         status,
			})
			if !errors.Is(err, model.ErrConflict) {
				t.Fatalf("expected ErrConflict on MySQL 1062 uk_gateway_trade (%s), got %v", status, err)
			}
		})
	}
}

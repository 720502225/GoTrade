package order

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"io"
	"math"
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

func TestComputeRequestHashDeterministicAndUnambiguous(t *testing.T) {
	h1 := ComputeRequestHash(101, 2, 19900)
	h2 := ComputeRequestHash(101, 2, 19900)
	if h1 != h2 {
		t.Fatalf("expected deterministic hash, got %q vs %q", h1, h2)
	}
	if len(h1) != 64 {
		t.Fatalf("expected 64-char sha256 hex digest, got len=%d (%q)", len(h1), h1)
	}
	if _, err := hex.DecodeString(h1); err != nil {
		t.Fatalf("expected valid hex digest, got err=%v", err)
	}

	// Ensure field boundaries cannot collide across different partitions of digits.
	cases := [][3]int64{
		{1, 23, 4},
		{12, 3, 4},
		{1, 2, 34},
		{101, 3, 19900},
		{101, 2, 19901},
		{102, 2, 19900},
	}
	seen := map[string][3]int64{
		h1: {101, 2, 19900},
	}
	for _, tc := range cases {
		h := ComputeRequestHash(uint64(tc[0]), int(tc[1]), tc[2])
		if prev, exists := seen[h]; exists {
			t.Fatalf("unexpected hash collision between %v and %v: %s", prev, tc, h)
		}
		seen[h] = tc
	}
}

func TestCreateOrderValidation(t *testing.T) {
	svc := NewService(nil, config.Config{})
	ctx := context.Background()

	tests := []struct {
		name    string
		userID  uint64
		req     CreateOrderRequest
		wantErr error
	}{
		{
			name:   "zero user id",
			userID: 0,
			req: CreateOrderRequest{
				SKUID:                1,
				Quantity:             1,
				ExpectedUnitPriceFen: 100,
				IdempotencyKey:       "idem-1",
			},
			wantErr: model.ErrUnauthorized,
		},
		{
			name:   "zero sku id",
			userID: 7,
			req: CreateOrderRequest{
				SKUID:                0,
				Quantity:             1,
				ExpectedUnitPriceFen: 100,
				IdempotencyKey:       "idem-2",
			},
			wantErr: model.ErrBadRequest,
		},
		{
			name:   "zero quantity",
			userID: 7,
			req: CreateOrderRequest{
				SKUID:                1,
				Quantity:             0,
				ExpectedUnitPriceFen: 100,
				IdempotencyKey:       "idem-3",
			},
			wantErr: model.ErrBadRequest,
		},
		{
			name:   "negative quantity",
			userID: 7,
			req: CreateOrderRequest{
				SKUID:                1,
				Quantity:             -2,
				ExpectedUnitPriceFen: 100,
				IdempotencyKey:       "idem-4",
			},
			wantErr: model.ErrBadRequest,
		},
		{
			name:   "zero expected unit price",
			userID: 7,
			req: CreateOrderRequest{
				SKUID:                1,
				Quantity:             1,
				ExpectedUnitPriceFen: 0,
				IdempotencyKey:       "idem-5",
			},
			wantErr: model.ErrBadRequest,
		},
		{
			name:   "negative expected unit price",
			userID: 7,
			req: CreateOrderRequest{
				SKUID:                1,
				Quantity:             1,
				ExpectedUnitPriceFen: -50,
				IdempotencyKey:       "idem-6",
			},
			wantErr: model.ErrBadRequest,
		},
		{
			name:   "empty idempotency key",
			userID: 7,
			req: CreateOrderRequest{
				SKUID:                1,
				Quantity:             1,
				ExpectedUnitPriceFen: 100,
				IdempotencyKey:       "",
			},
			wantErr: model.ErrBadRequest,
		},
		{
			name:   "whitespace idempotency key",
			userID: 7,
			req: CreateOrderRequest{
				SKUID:                1,
				Quantity:             1,
				ExpectedUnitPriceFen: 100,
				IdempotencyKey:       "   \t\n ",
			},
			wantErr: model.ErrBadRequest,
		},
		{
			name:   "idempotency key exceeds 80 chars",
			userID: 7,
			req: CreateOrderRequest{
				SKUID:                1,
				Quantity:             1,
				ExpectedUnitPriceFen: 100,
				IdempotencyKey:       strings.Repeat("k", 81),
			},
			wantErr: model.ErrBadRequest,
		},
		{
			name:   "total amount overflows int64",
			userID: 7,
			req: CreateOrderRequest{
				SKUID:                1,
				Quantity:             2,
				ExpectedUnitPriceFen: math.MaxInt64/2 + 1,
				IdempotencyKey:       "idem-overflow",
			},
			wantErr: model.ErrBadRequest,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			res, err := svc.CreateOrder(ctx, tc.userID, tc.req)
			if res != nil {
				t.Fatalf("expected nil result on validation failure, got %+v", res)
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected error %v, got %v", tc.wantErr, err)
			}
		})
	}
}

func TestValidateCreateOrderRequestBoundary(t *testing.T) {
	exact80 := strings.Repeat("a", 80)
	got, err := validateCreateOrderRequest(CreateOrderRequest{
		SKUID:                10,
		Quantity:             3,
		ExpectedUnitPriceFen: 2500,
		IdempotencyKey:       "  " + exact80 + "  ",
	})
	if err != nil {
		t.Fatalf("expected 80-char idempotency key to pass, got err=%v", err)
	}
	if got != exact80 {
		t.Fatalf("expected trimmed idempotency key, got len=%d", len(got))
	}
}

func TestValidateSKUSaleWindow(t *testing.T) {
	now := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	start := now.Add(-10 * time.Minute)
	end := now.Add(10 * time.Minute)
	futureStart := now.Add(5 * time.Minute)
	futureEnd := now.Add(20 * time.Minute)
	pastStart := now.Add(-20 * time.Minute)
	pastEnd := now.Add(-5 * time.Minute)

	tests := []struct {
		name    string
		sku     *model.ProductSKU
		now     time.Time
		wantErr error
	}{
		{
			name:    "nil sku",
			sku:     nil,
			now:     now,
			wantErr: model.ErrSaleNotActive,
		},
		{
			name: "draft sku",
			sku: &model.ProductSKU{
				Status:   model.SKUStatusDraft,
				SaleMode: model.SaleModeNormal,
			},
			now:     now,
			wantErr: model.ErrSaleNotActive,
		},
		{
			name: "off sale sku",
			sku: &model.ProductSKU{
				Status:   model.SKUStatusOffSale,
				SaleMode: model.SaleModeNormal,
			},
			now:     now,
			wantErr: model.ErrSaleNotActive,
		},
		{
			name: "normal on sale sku",
			sku: &model.ProductSKU{
				Status:   model.SKUStatusOnSale,
				SaleMode: model.SaleModeNormal,
			},
			now:     now,
			wantErr: nil,
		},
		{
			name: "flash sale active inside window",
			sku: &model.ProductSKU{
				Status:      model.SKUStatusOnSale,
				SaleMode:    model.SaleModeFlash,
				SaleStartAt: &start,
				SaleEndAt:   &end,
			},
			now:     now,
			wantErr: nil,
		},
		{
			name: "flash sale exact start boundary",
			sku: &model.ProductSKU{
				Status:      model.SKUStatusOnSale,
				SaleMode:    model.SaleModeFlash,
				SaleStartAt: &start,
				SaleEndAt:   &end,
			},
			now:     start,
			wantErr: nil,
		},
		{
			name: "flash sale exact end boundary",
			sku: &model.ProductSKU{
				Status:      model.SKUStatusOnSale,
				SaleMode:    model.SaleModeFlash,
				SaleStartAt: &start,
				SaleEndAt:   &end,
			},
			now:     end,
			wantErr: nil,
		},
		{
			name: "flash sale not started yet",
			sku: &model.ProductSKU{
				Status:      model.SKUStatusOnSale,
				SaleMode:    model.SaleModeFlash,
				SaleStartAt: &futureStart,
				SaleEndAt:   &futureEnd,
			},
			now:     now,
			wantErr: model.ErrSaleNotActive,
		},
		{
			name: "flash sale already ended",
			sku: &model.ProductSKU{
				Status:      model.SKUStatusOnSale,
				SaleMode:    model.SaleModeFlash,
				SaleStartAt: &pastStart,
				SaleEndAt:   &pastEnd,
			},
			now:     now,
			wantErr: model.ErrSaleNotActive,
		},
		{
			name: "flash sale missing window bounds",
			sku: &model.ProductSKU{
				Status:   model.SKUStatusOnSale,
				SaleMode: model.SaleModeFlash,
			},
			now:     now,
			wantErr: model.ErrSaleNotActive,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := validateSKUSaleWindow(tc.sku, tc.now)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected error %v, got %v", tc.wantErr, err)
			}
		})
	}
}

func TestReadAndCancelInputGuards(t *testing.T) {
	svc := NewService(nil, config.Config{})
	ctx := context.Background()

	if _, err := svc.GetOrder(ctx, 0, 1); !errors.Is(err, model.ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized for GetOrder userID=0, got %v", err)
	}
	if _, err := svc.GetOrder(ctx, 1, 0); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for GetOrder orderID=0, got %v", err)
	}
	if _, err := svc.ListOrders(ctx, 0, 20, 0); !errors.Is(err, model.ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized for ListOrders userID=0, got %v", err)
	}
	if _, err := svc.CancelOrder(ctx, 0, 1, model.CancelReasonUser); !errors.Is(err, model.ErrUnauthorized) {
		t.Fatalf("expected ErrUnauthorized for CancelOrder userID=0, got %v", err)
	}
	if _, err := svc.CancelOrder(ctx, 1, 0, model.CancelReasonUser); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for CancelOrder orderID=0, got %v", err)
	}
	if _, err := svc.CancelOrder(ctx, 1, 10, strings.Repeat("a", 65)); !errors.Is(err, model.ErrBadRequest) {
		t.Fatalf("expected ErrBadRequest for 65-char cancel reason, got %v", err)
	}
	if _, err := svc.CancelOrder(ctx, 1, 10, strings.Repeat("退", 65)); !errors.Is(err, model.ErrBadRequest) {
		t.Fatalf("expected ErrBadRequest for 65-rune UTF-8 cancel reason, got %v", err)
	}
	canceled, err := svc.CancelExpiredOrderByID(ctx, 0, time.Now().UTC())
	if err != nil || canceled {
		t.Fatalf("expected (false, nil) for CancelExpiredOrderByID orderID=0, got (%v, %v)", canceled, err)
	}
}

func TestGenerateOrderNo(t *testing.T) {
	now := time.Date(2026, 11, 24, 5, 15, 30, 0, time.UTC)
	n1, err := generateOrderNo(now)
	if err != nil {
		t.Fatalf("generateOrderNo failed: %v", err)
	}
	n2, err := generateOrderNo(now)
	if err != nil {
		t.Fatalf("generateOrderNo second call failed: %v", err)
	}
	if !strings.HasPrefix(n1, "GT20261124051530") {
		t.Fatalf("expected prefix GT20261124051530, got %q", n1)
	}
	if len(n1) != 32 || len(n1) > 40 {
		t.Fatalf("unexpected order number length %d (%q)", len(n1), n1)
	}
	if n1 == n2 {
		t.Fatalf("expected unique order numbers, both were %q", n1)
	}
}

func TestHandlerRoutesAndInputValidation(t *testing.T) {
	gin.SetMode(gin.TestMode)

	rateLimitHits := 0
	rateLimitMW := func(c *gin.Context) {
		rateLimitHits++
		c.Next()
	}

	svc := NewService(nil, config.Config{})
	h := NewHandler(svc, func(*gin.Context) uint64 { return 42 })

	r := gin.New()
	api := r.Group("/api/v1")
	h.RegisterRoutes(api, rateLimitMW)

	// Missing Idempotency-Key header hits rate limiter and returns 400.
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/orders", strings.NewReader(`{"skuId":1,"quantity":1,"expectedUnitPriceFen":100}`))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for missing Idempotency-Key, got %d body=%s", w.Code, w.Body.String())
	}
	if rateLimitHits != 1 {
		t.Fatalf("expected orderRateLimit middleware to run once, got %d", rateLimitHits)
	}

	// Invalid order id returns 400 on GET /orders/:id and POST /orders/:id/cancel.
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/v1/orders/abc", nil)
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid order id, got %d", w.Code)
	}

	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/v1/orders/0/cancel", nil)
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for zero order id cancel, got %d", w.Code)
	}

	// Invalid pagination params return 400 on GET /orders.
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/v1/orders?limit=0", nil)
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for limit=0, got %d", w.Code)
	}

	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/v1/orders?offset=-1", nil)
	r.ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for offset=-1, got %d", w.Code)
	}
}

type orderStubConnector struct {
	mu      sync.Mutex
	beginFn func() error
	queryFn func(query string, args []driver.NamedValue) (driver.Rows, error)
	execFn  func(query string, args []driver.NamedValue) (driver.Result, error)
}

func (c *orderStubConnector) Connect(context.Context) (driver.Conn, error) {
	return &orderStubConn{connector: c}, nil
}

func (c *orderStubConnector) Driver() driver.Driver { return orderStubDriver{} }

type orderStubDriver struct{}

func (orderStubDriver) Open(string) (driver.Conn, error) { return nil, errors.New("unused") }

type orderStubConn struct {
	connector *orderStubConnector
}

func (c *orderStubConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unused") }
func (c *orderStubConn) Close() error                        { return nil }
func (c *orderStubConn) Begin() (driver.Tx, error)           { return c.beginTx() }
func (c *orderStubConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return c.beginTx()
}

func (c *orderStubConn) beginTx() (driver.Tx, error) {
	c.connector.mu.Lock()
	fn := c.connector.beginFn
	c.connector.mu.Unlock()
	if fn != nil {
		if err := fn(); err != nil {
			return nil, err
		}
	}
	return &orderStubTx{}, nil
}

func (c *orderStubConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.connector.mu.Lock()
	fn := c.connector.queryFn
	c.connector.mu.Unlock()
	if fn == nil {
		return nil, errors.New("unexpected query: " + query)
	}
	return fn(query, args)
}

func (c *orderStubConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.connector.mu.Lock()
	fn := c.connector.execFn
	c.connector.mu.Unlock()
	if fn == nil {
		return nil, errors.New("unexpected exec: " + query)
	}
	return fn(query, args)
}

type orderStubTx struct{}

func (orderStubTx) Commit() error   { return nil }
func (orderStubTx) Rollback() error { return nil }

type orderStubRows struct {
	cols []string
	rows [][]driver.Value
	idx  int
}

func (r *orderStubRows) Columns() []string { return r.cols }
func (r *orderStubRows) Close() error      { return nil }
func (r *orderStubRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.idx])
	r.idx++
	return nil
}

type orderStubResult struct {
	lastID       int64
	rowsAffected int64
}

func (r orderStubResult) LastInsertId() (int64, error) { return r.lastID, nil }
func (r orderStubResult) RowsAffected() (int64, error) { return r.rowsAffected, nil }

func newOrderStubDB(t *testing.T, c *orderStubConnector) *sqlx.DB {
	t.Helper()
	db := sqlx.NewDb(sql.OpenDB(c), "mysql")
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func testTradeOrderCols() []string {
	return []string{
		"id", "order_no", "user_id", "merchant_id", "sku_id", "sku_title_snapshot",
		"unit_price_fen", "quantity", "total_amount_fen", "status", "idempotency_key",
		"request_hash", "expires_at", "paid_at", "canceled_at", "cancel_reason",
		"created_at", "updated_at",
	}
}

func testTradeOrderRow(id uint64, status string, expiresAt time.Time) []driver.Value {
	now := time.Now().UTC()
	return []driver.Value{
		int64(id), "GT20261124000001", int64(7), int64(3), int64(11), "Test SKU",
		int64(2500), int64(2), int64(5000), status, "idem-1",
		ComputeRequestHash(11, 2, 2500), expiresAt, nil, nil, nil,
		now, now,
	}
}

func testSKUCols() []string {
	return []string{
		"id", "merchant_id", "title", "price_fen", "status", "sale_mode",
		"sale_start_at", "sale_end_at", "version", "created_at", "updated_at",
	}
}

func testSKURow() []driver.Value {
	now := time.Now().UTC()
	return []driver.Value{
		int64(11), int64(3), "Test SKU", int64(2500), model.SKUStatusOnSale, model.SaleModeNormal,
		nil, nil, int64(1), now, now,
	}
}

func TestDeadlockRetryCreateOrder(t *testing.T) {
	ctx := context.Background()
	deadlockErr := &mysql.MySQLError{Number: 1213, Message: "Deadlock found when trying to get lock"}

	t.Run("retries twice on 1213 and succeeds on 3rd attempt", func(t *testing.T) {
		var txCount int
		var reserveAttempts int
		db := newOrderStubDB(t, &orderStubConnector{
			beginFn: func() error {
				txCount++
				return nil
			},
			queryFn: func(query string, args []driver.NamedValue) (driver.Rows, error) {
				switch {
				case strings.Contains(query, "WHERE user_id = ? AND idempotency_key = ?"):
					return &orderStubRows{cols: testTradeOrderCols()}, nil
				case strings.Contains(query, "FROM product_sku"):
					return &orderStubRows{cols: testSKUCols(), rows: [][]driver.Value{testSKURow()}}, nil
				case strings.Contains(query, "FROM trade_order WHERE id = ?"):
					return &orderStubRows{cols: testTradeOrderCols(), rows: [][]driver.Value{testTradeOrderRow(101, model.OrderStatusPendingPayment, time.Now().UTC().Add(15*time.Minute))}}, nil
				default:
					return nil, errors.New("unexpected query: " + query)
				}
			},
			execFn: func(query string, args []driver.NamedValue) (driver.Result, error) {
				if strings.Contains(query, "UPDATE sku_inventory") {
					reserveAttempts++
					if reserveAttempts < 3 {
						return nil, deadlockErr
					}
					return orderStubResult{rowsAffected: 1}, nil
				}
				return orderStubResult{lastID: 101, rowsAffected: 1}, nil
			},
		})

		svc := NewService(db, config.Config{})
		res, err := svc.CreateOrder(ctx, 7, CreateOrderRequest{
			SKUID:                11,
			Quantity:             2,
			ExpectedUnitPriceFen: 2500,
			IdempotencyKey:       "idem-1",
		})
		if err != nil {
			t.Fatalf("CreateOrder unexpected err = %v", err)
		}
		if res == nil || res.Order == nil || res.Order.ID != 101 || res.Replayed {
			t.Fatalf("unexpected CreateOrderResult: %+v", res)
		}
		if txCount != 3 || reserveAttempts != 3 {
			t.Fatalf("expected 3 attempts, got txCount=%d reserveAttempts=%d", txCount, reserveAttempts)
		}
	})

	t.Run("stops after maxDeadlockRetries on persistent 1213", func(t *testing.T) {
		var txCount int
		db := newOrderStubDB(t, &orderStubConnector{
			beginFn: func() error {
				txCount++
				return nil
			},
			queryFn: func(query string, args []driver.NamedValue) (driver.Rows, error) {
				switch {
				case strings.Contains(query, "WHERE user_id = ? AND idempotency_key = ?"):
					return &orderStubRows{cols: testTradeOrderCols()}, nil
				case strings.Contains(query, "FROM product_sku"):
					return &orderStubRows{cols: testSKUCols(), rows: [][]driver.Value{testSKURow()}}, nil
				case strings.Contains(query, "FROM trade_order WHERE id = ?"):
					return &orderStubRows{cols: testTradeOrderCols(), rows: [][]driver.Value{testTradeOrderRow(101, model.OrderStatusPendingPayment, time.Now().UTC().Add(15*time.Minute))}}, nil
				default:
					return nil, errors.New("unexpected query: " + query)
				}
			},
			execFn: func(query string, args []driver.NamedValue) (driver.Result, error) {
				if strings.Contains(query, "UPDATE sku_inventory") {
					return nil, deadlockErr
				}
				return orderStubResult{lastID: 101, rowsAffected: 1}, nil
			},
		})

		svc := NewService(db, config.Config{})
		_, err := svc.CreateOrder(ctx, 7, CreateOrderRequest{
			SKUID:                11,
			Quantity:             2,
			ExpectedUnitPriceFen: 2500,
			IdempotencyKey:       "idem-1",
		})
		if !isDeadlockErr(err) {
			t.Fatalf("expected MySQL 1213 error after max retries, got %v", err)
		}
		if txCount != maxDeadlockRetries {
			t.Fatalf("expected %d attempts, got %d", maxDeadlockRetries, txCount)
		}
	})

	t.Run("does not retry non-deadlock MySQL errors", func(t *testing.T) {
		var txCount int
		nonDeadlockErr := &mysql.MySQLError{Number: 1205, Message: "Lock wait timeout exceeded"}
		db := newOrderStubDB(t, &orderStubConnector{
			beginFn: func() error {
				txCount++
				return nil
			},
			queryFn: func(query string, args []driver.NamedValue) (driver.Rows, error) {
				switch {
				case strings.Contains(query, "WHERE user_id = ? AND idempotency_key = ?"):
					return &orderStubRows{cols: testTradeOrderCols()}, nil
				case strings.Contains(query, "FROM product_sku"):
					return nil, nonDeadlockErr
				default:
					return nil, errors.New("unexpected query: " + query)
				}
			},
		})

		svc := NewService(db, config.Config{})
		_, err := svc.CreateOrder(ctx, 7, CreateOrderRequest{
			SKUID:                11,
			Quantity:             2,
			ExpectedUnitPriceFen: 2500,
			IdempotencyKey:       "idem-1",
		})
		if err == nil || txCount != 1 {
			t.Fatalf("expected 1 attempt with error, got txCount=%d err=%v", txCount, err)
		}
	})
}

func TestDeadlockRetryCancelAndReasonBoundary(t *testing.T) {
	ctx := context.Background()
	deadlockErr := &mysql.MySQLError{Number: 1213, Message: "Deadlock found when trying to get lock"}

	t.Run("CancelOrder accepts 64-rune UTF-8 reason and retries 1213 deadlock", func(t *testing.T) {
		reason64 := strings.Repeat("退", 64)
		var txCount int
		var releaseAttempts int
		var savedReason any

		db := newOrderStubDB(t, &orderStubConnector{
			beginFn: func() error {
				txCount++
				return nil
			},
			queryFn: func(query string, args []driver.NamedValue) (driver.Rows, error) {
				switch {
				case strings.Contains(query, "FROM trade_order WHERE id = ? AND user_id = ? FOR UPDATE"):
					return &orderStubRows{cols: testTradeOrderCols(), rows: [][]driver.Value{testTradeOrderRow(55, model.OrderStatusPendingPayment, time.Now().UTC().Add(10*time.Minute))}}, nil
				case strings.Contains(query, "SELECT COUNT(1) FROM payment_record"):
					return &orderStubRows{cols: []string{"count"}, rows: [][]driver.Value{{int64(0)}}}, nil
				case strings.Contains(query, "FROM trade_order WHERE id = ? AND user_id = ?"):
					return &orderStubRows{cols: testTradeOrderCols(), rows: [][]driver.Value{testTradeOrderRow(55, model.OrderStatusCanceled, time.Now().UTC().Add(10*time.Minute))}}, nil
				default:
					return nil, errors.New("unexpected query: " + query)
				}
			},
			execFn: func(query string, args []driver.NamedValue) (driver.Result, error) {
				if strings.Contains(query, "UPDATE trade_order") {
					savedReason = args[2].Value
				}
				if strings.Contains(query, "UPDATE sku_inventory") {
					releaseAttempts++
					if releaseAttempts < 3 {
						return nil, deadlockErr
					}
				}
				return orderStubResult{rowsAffected: 1}, nil
			},
		})

		svc := NewService(db, config.Config{})
		ord, err := svc.CancelOrder(ctx, 7, 55, "  "+reason64+"  ")
		if err != nil {
			t.Fatalf("CancelOrder unexpected err = %v", err)
		}
		if ord == nil || ord.Status != model.OrderStatusCanceled {
			t.Fatalf("unexpected canceled order: %+v", ord)
		}
		if savedReason != reason64 {
			t.Fatalf("expected trimmed 64-rune reason to be saved, got %v", savedReason)
		}
		if txCount != 3 || releaseAttempts != 3 {
			t.Fatalf("expected 3 attempts, got txCount=%d releaseAttempts=%d", txCount, releaseAttempts)
		}
	})

	t.Run("CancelExpiredOrderByID retries 1213 deadlock and succeeds on 3rd attempt", func(t *testing.T) {
		now := time.Now().UTC()
		var txCount int
		var releaseAttempts int

		db := newOrderStubDB(t, &orderStubConnector{
			beginFn: func() error {
				txCount++
				return nil
			},
			queryFn: func(query string, args []driver.NamedValue) (driver.Rows, error) {
				switch {
				case strings.Contains(query, "FROM trade_order WHERE id = ? FOR UPDATE"):
					return &orderStubRows{cols: testTradeOrderCols(), rows: [][]driver.Value{testTradeOrderRow(77, model.OrderStatusPendingPayment, now.Add(-time.Minute))}}, nil
				case strings.Contains(query, "SELECT COUNT(1) FROM payment_record"):
					return &orderStubRows{cols: []string{"count"}, rows: [][]driver.Value{{int64(0)}}}, nil
				default:
					return nil, errors.New("unexpected query: " + query)
				}
			},
			execFn: func(query string, args []driver.NamedValue) (driver.Result, error) {
				if strings.Contains(query, "UPDATE sku_inventory") {
					releaseAttempts++
					if releaseAttempts < 3 {
						return nil, deadlockErr
					}
				}
				return orderStubResult{rowsAffected: 1}, nil
			},
		})

		svc := NewService(db, config.Config{})
		canceled, err := svc.CancelExpiredOrderByID(ctx, 77, now)
		if err != nil {
			t.Fatalf("CancelExpiredOrderByID unexpected err = %v", err)
		}
		if !canceled {
			t.Fatalf("expected canceled=true")
		}
		if txCount != 3 || releaseAttempts != 3 {
			t.Fatalf("expected 3 attempts, got txCount=%d releaseAttempts=%d", txCount, releaseAttempts)
		}
	})

	t.Run("CancelExpiredOrderByID returns 1213 after exhausting retries", func(t *testing.T) {
		now := time.Now().UTC()
		var txCount int

		db := newOrderStubDB(t, &orderStubConnector{
			beginFn: func() error {
				txCount++
				return nil
			},
			queryFn: func(query string, args []driver.NamedValue) (driver.Rows, error) {
				switch {
				case strings.Contains(query, "FROM trade_order WHERE id = ? FOR UPDATE"):
					return &orderStubRows{cols: testTradeOrderCols(), rows: [][]driver.Value{testTradeOrderRow(77, model.OrderStatusPendingPayment, now.Add(-time.Minute))}}, nil
				case strings.Contains(query, "SELECT COUNT(1) FROM payment_record"):
					return &orderStubRows{cols: []string{"count"}, rows: [][]driver.Value{{int64(0)}}}, nil
				default:
					return nil, errors.New("unexpected query: " + query)
				}
			},
			execFn: func(query string, args []driver.NamedValue) (driver.Result, error) {
				if strings.Contains(query, "UPDATE sku_inventory") {
					return nil, deadlockErr
				}
				return orderStubResult{rowsAffected: 1}, nil
			},
		})

		svc := NewService(db, config.Config{})
		canceled, err := svc.CancelExpiredOrderByID(ctx, 77, now)
		if canceled || !isDeadlockErr(err) {
			t.Fatalf("expected (false, 1213 err), got (%v, %v)", canceled, err)
		}
		if txCount != maxDeadlockRetries {
			t.Fatalf("expected %d attempts, got %d", maxDeadlockRetries, txCount)
		}
	})
}

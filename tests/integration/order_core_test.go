package integration

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/redis/go-redis/v9"

	"gotrade/internal/auth"
	"gotrade/internal/cache"
	"gotrade/internal/config"
	"gotrade/internal/merchant"
	"gotrade/internal/model"
	"gotrade/internal/order"
	"gotrade/internal/payment"
	"gotrade/internal/product"
	"gotrade/internal/store"
)

type testEnv struct {
	cfg         config.Config
	db          *sqlx.DB
	rdb         *redis.Client
	skuCache    *cache.SKUCache
	authSvc     *auth.Service
	merchantSvc *merchant.Service
	productSvc  *product.Service
	orderSvc    *order.Service
	paymentSvc  *payment.Service
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	cfg := config.Load()
	db, err := store.NewMySQL(cfg.MySQLDSN)
	if err != nil {
		t.Fatalf("connect mysql: %v", err)
	}
	rdb, err := store.NewRedis(cfg.RedisAddr, cfg.RedisPassword)
	if err != nil {
		_ = db.Close()
		t.Fatalf("connect redis: %v", err)
	}
	t.Cleanup(func() { _ = rdb.Close(); _ = db.Close() })
	skuCache := cache.NewSKUCache(db, rdb, cfg.CacheEnabled)
	authSvc := auth.NewService(db, cfg)
	merchantSvc := merchant.NewService(db, authSvc, cfg.DefaultMockWebhookURL)
	return &testEnv{
		cfg: cfg, db: db, rdb: rdb, skuCache: skuCache,
		authSvc: authSvc, merchantSvc: merchantSvc,
		productSvc: product.NewService(db, merchantSvc, skuCache, skuCache),
		orderSvc:   order.NewService(db, cfg),
		paymentSvc: payment.NewService(db, cfg),
	}
}

func mustCreateBuyer(t *testing.T, env *testEnv) uint64 {
	t.Helper()
	u, err := env.authSvc.Register(context.Background(), fmt.Sprintf("u_%d_%d", time.Now().UnixNano(), rand.Int63()), "pass123456")
	if err != nil {
		t.Fatalf("register buyer: %v", err)
	}
	return u.ID
}

func mustCreateMerchantAndSKU(t *testing.T, env *testEnv, webhookURL string, stock int, priceFen int64) (merchantUserID, merchantID, skuID uint64) {
	t.Helper()
	ctx := context.Background()
	merchantUserID = mustCreateBuyer(t, env)
	m, _, err := env.merchantSvc.CreateMerchant(ctx, merchantUserID, fmt.Sprintf("m_%d_%d", time.Now().UnixNano(), rand.Int63()), webhookURL, "whsec_test_secret")
	if err != nil {
		t.Fatalf("create merchant: %v", err)
	}
	sku, err := env.productSvc.CreateSKU(ctx, merchantUserID, product.CreateSKURequest{
		Title: "Integration Test SKU", PriceFen: priceFen, InitialStock: stock,
		Status: model.SKUStatusOnSale, SaleMode: model.SaleModeNormal,
	})
	if err != nil {
		t.Fatalf("create sku: %v", err)
	}
	return merchantUserID, m.ID, sku.SKU.ID
}

func mustLoadInv(t *testing.T, db *sqlx.DB, skuID uint64) (inv model.SKUInventory) {
	t.Helper()
	if err := db.Get(&inv, `SELECT sku_id, total_stock, available, reserved, sold, updated_at FROM sku_inventory WHERE sku_id = ?`, skuID); err != nil {
		t.Fatalf("query sku_inventory: %v", err)
	}
	return inv
}

func TestAntiOversell_1000Concurrent_10Stock(t *testing.T) {
	env := newTestEnv(t)
	_, _, skuID := mustCreateMerchantAndSKU(t, env, "", 10, 10000)
	buyerID := mustCreateBuyer(t, env)

	start := make(chan struct{})
	var wg sync.WaitGroup
	var okCount, insufficientCount, otherErr atomic.Int64
	wg.Add(1000)
	for i := 0; i < 1000; i++ {
		go func(idx int) {
			defer wg.Done()
			<-start
			_, err := env.orderSvc.CreateOrder(context.Background(), buyerID, order.CreateOrderRequest{
				SKUID: skuID, Quantity: 1, ExpectedUnitPriceFen: 10000,
				IdempotencyKey: fmt.Sprintf("oversell-%d-%d", skuID, idx),
			})
			switch {
			case err == nil:
				okCount.Add(1)
			case errors.Is(err, model.ErrInsufficientStock):
				insufficientCount.Add(1)
			default:
				if otherErr.Add(1) == 1 {
					t.Errorf("unexpected create order err: %v", err)
				}
			}
		}(i)
	}
	close(start)
	wg.Wait()

	if okCount.Load() != 10 || insufficientCount.Load() != 990 || otherErr.Load() != 0 {
		t.Fatalf("counts mismatch: ok=%d insufficient=%d other=%d", okCount.Load(), insufficientCount.Load(), otherErr.Load())
	}
	var orderCount int
	if err := env.db.Get(&orderCount, `SELECT COUNT(*) FROM trade_order WHERE sku_id = ?`, skuID); err != nil || orderCount != 10 {
		t.Fatalf("trade_order count = %d (err=%v), want 10", orderCount, err)
	}
	if inv := mustLoadInv(t, env.db, skuID); inv.TotalStock != 10 || inv.Available != 0 || inv.Reserved != 10 || inv.Sold != 0 {
		t.Fatalf("inventory = %+v, want total=10 available=0 reserved=10 sold=0", inv)
	}
}

func TestOrderIdempotency_ConcurrentReplayAndConflicts(t *testing.T) {
	env := newTestEnv(t)
	_, _, skuID := mustCreateMerchantAndSKU(t, env, "", 10, 19900)
	buyerID := mustCreateBuyer(t, env)
	idemKey := fmt.Sprintf("idem-%d-%d", time.Now().UnixNano(), rand.Int63())

	start := make(chan struct{})
	orderNos, errs := make([]string, 20), make([]error, 20)
	var wg sync.WaitGroup
	wg.Add(20)
	for i := 0; i < 20; i++ {
		go func(idx int) {
			defer wg.Done()
			<-start
			res, err := env.orderSvc.CreateOrder(context.Background(), buyerID, order.CreateOrderRequest{
				SKUID: skuID, Quantity: 1, ExpectedUnitPriceFen: 19900, IdempotencyKey: idemKey,
			})
			errs[idx] = err
			if res != nil && res.Order != nil {
				orderNos[idx] = res.Order.OrderNo
			}
		}(i)
	}
	close(start)
	wg.Wait()

	for i := 0; i < 20; i++ {
		if errs[i] != nil || orderNos[i] == "" || orderNos[i] != orderNos[0] {
			t.Fatalf("goroutine %d: err=%v orderNo=%q want %q", i, errs[i], orderNos[i], orderNos[0])
		}
	}
	var orderCount int
	if err := env.db.Get(&orderCount, `SELECT COUNT(*) FROM trade_order WHERE sku_id = ?`, skuID); err != nil || orderCount != 1 {
		t.Fatalf("trade_order count = %d (err=%v), want 1", orderCount, err)
	}
	if inv := mustLoadInv(t, env.db, skuID); inv.Reserved != 1 {
		t.Fatalf("reserved = %d, want 1", inv.Reserved)
	}
	if _, err := env.orderSvc.CreateOrder(context.Background(), buyerID, order.CreateOrderRequest{
		SKUID: skuID, Quantity: 2, ExpectedUnitPriceFen: 19900, IdempotencyKey: idemKey,
	}); !errors.Is(err, model.ErrIdempotencyClash) {
		t.Fatalf("idem clash err = %v, want ErrIdempotencyClash", err)
	}
	if _, err := env.orderSvc.CreateOrder(context.Background(), buyerID, order.CreateOrderRequest{
		SKUID: skuID, Quantity: 1, ExpectedUnitPriceFen: 19901, IdempotencyKey: idemKey + "-price",
	}); !errors.Is(err, model.ErrPriceChanged) {
		t.Fatalf("price mismatch err = %v, want ErrPriceChanged", err)
	}
}

func TestPaymentCallbackIdempotency_5xReplay(t *testing.T) {
	env := newTestEnv(t)
	ctx := context.Background()
	_, _, skuID := mustCreateMerchantAndSKU(t, env, "", 5, 25000)
	buyerID := mustCreateBuyer(t, env)

	ordRes, err := env.orderSvc.CreateOrder(ctx, buyerID, order.CreateOrderRequest{
		SKUID: skuID, Quantity: 1, ExpectedUnitPriceFen: 25000,
		IdempotencyKey: fmt.Sprintf("pay-%d-%d", time.Now().UnixNano(), rand.Int63()),
	})
	if err != nil {
		t.Fatalf("create order: %v", err)
	}
	payRec, err := env.paymentSvc.CreatePayment(ctx, buyerID, ordRes.Order.ID)
	if err != nil {
		t.Fatalf("create payment: %v", err)
	}

	cbReq := payment.CallbackRequest{
		PaymentNo: payRec.PaymentNo, GatewayTradeNo: "GW-" + payRec.PaymentNo,
		AmountFen: ordRes.Order.TotalAmountFen, Status: model.PaymentStatusSucceeded,
	}
	if first, err := env.paymentSvc.HandleCallback(ctx, cbReq); err != nil || first.Idempotent || first.OrderStatus != model.OrderStatusPaid {
		t.Fatalf("first callback = (%+v, %v), want non-idempotent PAID", first, err)
	}

	start := make(chan struct{})
	resList, errs := make([]*payment.CallbackResult, 4), make([]error, 4)
	var wg sync.WaitGroup
	wg.Add(4)
	for i := 0; i < 4; i++ {
		go func(idx int) {
			defer wg.Done()
			<-start
			resList[idx], errs[idx] = env.paymentSvc.HandleCallback(ctx, cbReq)
		}(i)
	}
	close(start)
	wg.Wait()

	for i := 0; i < 4; i++ {
		if errs[i] != nil || !resList[i].Idempotent || resList[i].OrderStatus != model.OrderStatusPaid {
			t.Fatalf("replay %d = (%+v, %v), want idempotent PAID", i, resList[i], errs[i])
		}
	}
	if inv := mustLoadInv(t, env.db, skuID); inv.Reserved != 0 || inv.Sold != 1 {
		t.Fatalf("inventory = %+v, want reserved=0 sold=1", inv)
	}
	var outboxCount int
	if err := env.db.Get(&outboxCount, `SELECT COUNT(*) FROM outbox_event WHERE aggregate_id = ?`, ordRes.Order.ID); err != nil || outboxCount != 1 {
		t.Fatalf("outbox_event count = %d (err=%v), want 1", outboxCount, err)
	}
}

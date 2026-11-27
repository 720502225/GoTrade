package integration

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"
	"github.com/redis/go-redis/v9"

	"gotrade/internal/cache"
	"gotrade/internal/config"
	"gotrade/internal/jobs"
	"gotrade/internal/model"
	"gotrade/internal/mq"
	"gotrade/internal/order"
	"gotrade/internal/outbox"
	"gotrade/internal/payment"
	"gotrade/internal/ratelimit"
	"gotrade/internal/store"
)

type rfErrPub struct{ err error }

func (p rfErrPub) Publish(context.Context, string, string, []byte) error { return p.err }

func rfMust(t *testing.T, err error, msg string) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: %v", msg, err)
	}
}

func rfOpenDB(t *testing.T) (*sqlx.DB, config.Config) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping integration test in -short mode")
	}
	cfg := config.Load()
	cfg.SyncWebhookForBench = false
	db, err := store.NewMySQL(cfg.MySQLDSN)
	if err != nil {
		if os.Getenv("GOTRADE_INTEGRATION") != "1" {
			t.Skipf("mysql unavailable: %v", err)
		}
		t.Fatalf("connect mysql: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db, cfg
}

func rfSeedBase(t *testing.T, db *sqlx.DB, webhookURL string) (merchantID, buyerID uint64) {
	t.Helper()
	r1, err := db.Exec(`INSERT INTO app_user (username, password_hash, role, status) VALUES (?, 'x', ?, 'ACTIVE')`, "rf_m_"+uuid.NewString()[:16], model.RoleMerchant)
	rfMust(t, err, "seed merchant user")
	ownerID, _ := r1.LastInsertId()
	r2, err := db.Exec(`INSERT INTO merchant (owner_user_id, name, webhook_url, webhook_secret, status) VALUES (?, 'RFShop', ?, 'rf-secret', 'ACTIVE')`, ownerID, webhookURL)
	rfMust(t, err, "seed merchant")
	mID, _ := r2.LastInsertId()
	r3, err := db.Exec(`INSERT INTO app_user (username, password_hash, role, status) VALUES (?, 'x', ?, 'ACTIVE')`, "rf_b_"+uuid.NewString()[:16], model.RoleCustomer)
	rfMust(t, err, "seed buyer")
	bID, _ := r3.LastInsertId()
	return uint64(mID), uint64(bID)
}

func rfSeedSKU(t *testing.T, db *sqlx.DB, merchantID uint64, stock int) uint64 {
	t.Helper()
	res, err := db.Exec(`INSERT INTO product_sku (merchant_id, title, price_fen, status, sale_mode) VALUES (?, 'RF-SKU', 1000, ?, ?)`, merchantID, model.SKUStatusOnSale, model.SaleModeNormal)
	rfMust(t, err, "seed sku")
	id, _ := res.LastInsertId()
	_, err = db.Exec(`INSERT INTO sku_inventory (sku_id, total_stock, available, reserved, sold) VALUES (?, ?, ?, 0, 0)`, id, stock, stock)
	rfMust(t, err, "seed inventory")
	return uint64(id)
}

func rfCreateAndPay(t *testing.T, ctx context.Context, orderSvc *order.Service, paySvc *payment.Service, buyerID, skuID uint64) (*model.TradeOrder, *payment.CallbackResult) {
	t.Helper()
	ordRes, err := orderSvc.CreateOrder(ctx, buyerID, order.CreateOrderRequest{SKUID: skuID, Quantity: 1, ExpectedUnitPriceFen: 1000, IdempotencyKey: "rf-" + uuid.NewString()})
	rfMust(t, err, "CreateOrder")
	pr, err := paySvc.CreatePayment(ctx, buyerID, ordRes.Order.ID)
	rfMust(t, err, "CreatePayment")
	cbRes, err := paySvc.HandleCallback(ctx, payment.CallbackRequest{PaymentNo: pr.PaymentNo, GatewayTradeNo: "GW-" + pr.PaymentNo, AmountFen: pr.AmountFen, Status: model.PaymentStatusSucceeded})
	rfMust(t, err, "HandleCallback")
	return ordRes.Order, cbRes
}

func TestPaymentVsCancelRace_100Rounds(t *testing.T) {
	ctx := context.Background()
	db, cfg := rfOpenDB(t)
	orderSvc, paySvc := order.NewService(db, cfg), payment.NewService(db, cfg)
	merchantID, buyerID := rfSeedBase(t, db, "")
	paidCount, canceledCount := 0, 0

	for i := 0; i < 100; i++ {
		skuID := rfSeedSKU(t, db, merchantID, 1)
		ordRes, err := orderSvc.CreateOrder(ctx, buyerID, order.CreateOrderRequest{SKUID: skuID, Quantity: 1, ExpectedUnitPriceFen: 1000, IdempotencyKey: fmt.Sprintf("race-%s-%d", uuid.NewString()[:8], i)})
		rfMust(t, err, "CreateOrder")
		pr, err := paySvc.CreatePayment(ctx, buyerID, ordRes.Order.ID)
		rfMust(t, err, "CreatePayment")

		start := make(chan struct{})
		var wg sync.WaitGroup
		var cbErr, cancelErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_, cbErr = paySvc.HandleCallback(ctx, payment.CallbackRequest{PaymentNo: pr.PaymentNo, GatewayTradeNo: "GW-" + pr.PaymentNo, AmountFen: pr.AmountFen, Status: model.PaymentStatusSucceeded})
		}()
		go func() {
			defer wg.Done()
			<-start
			_, cancelErr = orderSvc.CancelOrder(ctx, buyerID, ordRes.Order.ID, model.CancelReasonUser)
		}()
		close(start)
		wg.Wait()

		rfMust(t, cbErr, fmt.Sprintf("round %d HandleCallback", i))
		if cancelErr != nil && !errors.Is(cancelErr, model.ErrInvalidState) {
			t.Fatalf("round %d unexpected CancelOrder error: %v", i, cancelErr)
		}

		var st string
		var inv model.SKUInventory
		var refunds []string
		rfMust(t, db.Get(&st, `SELECT status FROM trade_order WHERE id = ?`, ordRes.Order.ID), "query order")
		rfMust(t, db.Get(&inv, `SELECT sku_id, total_stock, available, reserved, sold, updated_at FROM sku_inventory WHERE sku_id = ?`, skuID), "query inventory")
		rfMust(t, db.Select(&refunds, `SELECT reason FROM refund_record WHERE order_id = ?`, ordRes.Order.ID), "query refunds")

		switch st {
		case model.OrderStatusPaid:
			paidCount++
			if inv.Available != 0 || inv.Reserved != 0 || inv.Sold != 1 || len(refunds) != 0 {
				t.Fatalf("round %d PAID invariant broken: inv=%+v refunds=%v", i, inv, refunds)
			}
			_, _ = db.Exec(`DELETE FROM outbox_event WHERE aggregate_id = ?`, ordRes.Order.ID)
		case model.OrderStatusCanceled:
			canceledCount++
			if inv.Available != 1 || inv.Reserved != 0 || inv.Sold != 0 || len(refunds) != 1 || refunds[0] != model.RefundReasonLatePayment {
				t.Fatalf("round %d CANCELED invariant broken: inv=%+v refunds=%v", i, inv, refunds)
			}
		default:
			t.Fatalf("round %d invalid final status %q", i, st)
		}
	}
	t.Logf("100 race rounds passed: paid=%d canceled=%d", paidCount, canceledCount)
}

func TestOutboxAndWebhook_RetryAndIdempotentDelivery(t *testing.T) {
	ctx := context.Background()
	db, cfg := rfOpenDB(t)
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) <= 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	merchantID, buyerID := rfSeedBase(t, db, srv.URL)
	ord, _ := rfCreateAndPay(t, ctx, order.NewService(db, cfg), payment.NewService(db, cfg), buyerID, rfSeedSKU(t, db, merchantID, 1))

	var evs []model.OutboxEvent
	rfMust(t, db.Select(&evs, `SELECT event_id, payload, status FROM outbox_event WHERE aggregate_id = ?`, ord.ID), "query outbox")
	if len(evs) != 1 || evs[0].Status != model.OutboxStatusPending {
		t.Fatalf("expected 1 PENDING outbox_event, got %+v", evs)
	}
	ev := evs[0]
	_, _ = db.Exec(`UPDATE outbox_event SET status = 'SENT' WHERE status IN ('PENDING','IN_FLIGHT') AND event_id <> ?`, ev.EventID)

	_ = store.EnsureKafkaTopic(ctx, cfg.KafkaBrokers, cfg.KafkaPaymentTopic, 3)
	producer, err := store.NewKafkaProducer(cfg.KafkaBrokers)
	rfMust(t, err, "NewKafkaProducer")
	defer producer.Close()

	_, err = outbox.NewRelay(db, mq.NewKafkaPublisher(producer), cfg).DispatchOnce(ctx)
	rfMust(t, err, "DispatchOnce")
	var outboxStatus string
	if err := db.Get(&outboxStatus, `SELECT status FROM outbox_event WHERE event_id = ?`, ev.EventID); err != nil || outboxStatus != model.OutboxStatusSent {
		t.Fatalf("expected outbox SENT, got status=%q err=%v", outboxStatus, err)
	}

	consumer, err := mq.NewWebhookConsumer(db, cfg)
	rfMust(t, err, "NewWebhookConsumer")
	defer consumer.Close()
	rfMust(t, consumer.ProcessMessage(ctx, []byte(ev.Payload)), "ProcessMessage")

	var delStatus string
	if err := db.Get(&delStatus, `SELECT status FROM merchant_webhook_delivery WHERE event_id = ? AND merchant_id = ?`, ev.EventID, merchantID); err != nil || delStatus != model.DeliveryStatusSucceeded {
		t.Fatalf("expected delivery SUCCEEDED, got status=%q err=%v", delStatus, err)
	}
	if hits.Load() != 3 {
		t.Fatalf("expected 3 webhook hits, got %d", hits.Load())
	}
	for i := 0; i < 3; i++ {
		rfMust(t, consumer.ProcessMessage(ctx, []byte(ev.Payload)), "duplicate ProcessMessage")
	}
	if hits.Load() != 3 {
		t.Fatalf("expected hits to remain 3 after 3 redeliveries, got %d", hits.Load())
	}
}

func TestOutboxRecovery_BrokerDownThenRecovered(t *testing.T) {
	ctx := context.Background()
	db, cfg := rfOpenDB(t)
	merchantID, buyerID := rfSeedBase(t, db, "")
	_, cbRes := rfCreateAndPay(t, ctx, order.NewService(db, cfg), payment.NewService(db, cfg), buyerID, rfSeedSKU(t, db, merchantID, 1))
	_, _ = db.Exec(`UPDATE outbox_event SET status = 'SENT' WHERE status IN ('PENDING','IN_FLIGHT') AND event_id <> ?`, cbRes.OutboxEventID)

	_, err := outbox.NewRelay(db, rfErrPub{err: errors.New("broker down")}, cfg).DispatchOnce(ctx)
	rfMust(t, err, "DispatchOnce down broker")
	var ev model.OutboxEvent
	rfMust(t, db.Get(&ev, `SELECT event_id, status, attempts FROM outbox_event WHERE event_id = ?`, cbRes.OutboxEventID), "query outbox")
	if ev.Status != model.OutboxStatusPending || ev.Attempts != 1 {
		t.Fatalf("expected PENDING attempts=1, got status=%s attempts=%d", ev.Status, ev.Attempts)
	}

	_, err = db.Exec(`UPDATE outbox_event SET next_retry_at = UTC_TIMESTAMP(3) WHERE event_id = ?`, cbRes.OutboxEventID)
	rfMust(t, err, "reset next_retry_at")
	time.Sleep(5 * time.Millisecond)

	_ = store.EnsureKafkaTopic(ctx, cfg.KafkaBrokers, cfg.KafkaPaymentTopic, 3)
	producer, err := store.NewKafkaProducer(cfg.KafkaBrokers)
	rfMust(t, err, "NewKafkaProducer")
	defer producer.Close()

	_, err = outbox.NewRelay(db, mq.NewKafkaPublisher(producer), cfg).DispatchOnce(ctx)
	rfMust(t, err, "DispatchOnce recovered")
	if err := db.Get(&ev.Status, `SELECT status FROM outbox_event WHERE event_id = ?`, cbRes.OutboxEventID); err != nil || ev.Status != model.OutboxStatusSent {
		t.Fatalf("expected SENT after recovery, got status=%q err=%v", ev.Status, err)
	}
}

func TestTimeoutScannerAndRedisDegradation(t *testing.T) {
	ctx := context.Background()
	db, cfg := rfOpenDB(t)
	cfg.OrderExpireDuration, cfg.TimeoutBatchSize, cfg.RateLimitEnabled = 1*time.Second, 50, true
	orderSvc, paySvc := order.NewService(db, cfg), payment.NewService(db, cfg)
	scanner := jobs.NewTimeoutScanner(db, orderSvc, cfg)

	merchantID, buyerID := rfSeedBase(t, db, "")
	skuID := rfSeedSKU(t, db, merchantID, 2)
	ord1, _ := rfCreateAndPay(t, ctx, orderSvc, paySvc, buyerID, skuID)
	ord2Res, err := orderSvc.CreateOrder(ctx, buyerID, order.CreateOrderRequest{SKUID: skuID, Quantity: 1, ExpectedUnitPriceFen: 1000, IdempotencyKey: "rf-timeout-" + uuid.NewString()})
	rfMust(t, err, "create order 2")
	// Backdate ord2 expires_at so it sorts to the head of idx_expiring_orders even if prior benchmark orders exist in DB.
	_, err = db.Exec(`UPDATE trade_order SET expires_at = '2000-01-01 00:00:00.000' WHERE id = ?`, ord2Res.Order.ID)
	rfMust(t, err, "backdate ord2 expires_at")

	_, err = scanner.ScanOnce(ctx)
	rfMust(t, err, "ScanOnce")
	var st1, st2 string
	var inv model.SKUInventory
	rfMust(t, db.Get(&st1, `SELECT status FROM trade_order WHERE id = ?`, ord1.ID), "query ord1")
	rfMust(t, db.Get(&st2, `SELECT status FROM trade_order WHERE id = ?`, ord2Res.Order.ID), "query ord2")
	rfMust(t, db.Get(&inv, `SELECT sku_id, total_stock, available, reserved, sold, updated_at FROM sku_inventory WHERE sku_id = ?`, skuID), "query inv")
	if st1 != model.OrderStatusPaid || st2 != model.OrderStatusCanceled || inv.Available != 1 || inv.Reserved != 0 || inv.Sold != 1 {
		t.Fatalf("timeout assertions failed: st1=%s st2=%s inv=%+v", st1, st2, inv)
	}

	badRdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:19999", DialTimeout: 100 * time.Millisecond})
	defer func() { _ = badRdb.Close() }()
	sku, hit, err := cache.NewSKUCache(db, badRdb, true).GetSKU(ctx, skuID)
	if err != nil || sku == nil || sku.ID != skuID || hit {
		t.Fatalf("expected MySQL degradation on dead Redis: sku=%+v hit=%v err=%v", sku, hit, err)
	}
	allowed, reason, err := ratelimit.NewLimiter(badRdb, cfg).Allow(ctx, 1, skuID)
	if err != nil || !allowed {
		t.Fatalf("expected local fallback allow on dead Redis: allowed=%v reason=%q err=%v", allowed, reason, err)
	}
}

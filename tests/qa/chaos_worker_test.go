package qa

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jmoiron/sqlx"
	"gotrade/internal/config"
	"gotrade/internal/jobs"
	"gotrade/internal/model"
	"gotrade/internal/mq"
	"gotrade/internal/order"
	"gotrade/internal/outbox"
	"gotrade/internal/store"
)

func openChaosDB(t *testing.T) (config.Config, *sqlx.DB) {
	t.Helper()
	cfg := config.Load()
	db, err := store.NewMySQL(cfg.MySQLDSN)
	if err != nil {
		t.Fatalf("mysql: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return cfg, db
}

func mustExec(t *testing.T, db *sqlx.DB, q string, args ...any) uint64 {
	t.Helper()
	res, err := db.Exec(q, args...)
	if err != nil {
		t.Fatalf("exec %q: %v", q, err)
	}
	id, _ := res.LastInsertId()
	return uint64(id)
}

func insertChaosMerchant(t *testing.T, db *sqlx.DB, ownerID uint64, url string) uint64 {
	t.Helper()
	mid := mustExec(t, db, `INSERT INTO merchant (owner_user_id, name, webhook_url, webhook_secret, status) VALUES (?, ?, ?, 'chaos-secret', 'ACTIVE')`,
		ownerID, fmt.Sprintf("chaos-m-%d", ownerID), url)
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM merchant_webhook_delivery WHERE merchant_id = ?`, mid)
		_, _ = db.Exec(`DELETE FROM merchant WHERE id = ?`, mid)
	})
	return mid
}

func TestChaos_DualOutboxRelays_And_ExpiredLeaseReclaim(t *testing.T) {
	cfg, db := openChaosDB(t)
	prod, err := store.NewKafkaProducer(cfg.KafkaBrokers)
	if err != nil {
		t.Fatalf("kafka producer: %v", err)
	}
	t.Cleanup(prod.Close)

	tag := time.Now().UnixNano()
	topic := fmt.Sprintf("gotrade.qa.relay.%d", tag)
	t.Cleanup(func() { _, _ = db.Exec(`DELETE FROM outbox_event WHERE topic = ?`, topic) })
	for i := 0; i < 20; i++ {
		mustExec(t, db, `INSERT INTO outbox_event (event_id, event_type, aggregate_type, aggregate_id, topic, payload, status, next_retry_at) VALUES (?, 'PAYMENT_SUCCEEDED', 'ORDER', ?, ?, '{"ok":true}', 'PENDING', UTC_TIMESTAMP(3) - INTERVAL 1 SECOND)`,
			fmt.Sprintf("cr-%d-%02d", tag, i), uint64(i+1), topic)
	}
	mustExec(t, db, `INSERT INTO outbox_event (event_id, event_type, aggregate_type, aggregate_id, topic, payload, status, next_retry_at, locked_until) VALUES (?, 'PAYMENT_SUCCEEDED', 'ORDER', 999, ?, '{"crashed":true}', 'IN_FLIGHT', UTC_TIMESTAMP(3) - INTERVAL 1 MINUTE, UTC_TIMESTAMP(3) - INTERVAL 1 MINUTE)`,
		fmt.Sprintf("cr-%d-99", tag), topic)

	cfg.OutboxBatchSize = 7
	pub := mq.NewKafkaPublisher(prod)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	start, errCh := make(chan struct{}), make(chan error, 2)
	var wg sync.WaitGroup
	for _, r := range []*outbox.Relay{outbox.NewRelay(db, pub, cfg), outbox.NewRelay(db, pub, cfg)} {
		wg.Add(1)
		go func(relay *outbox.Relay) {
			defer wg.Done()
			<-start
			for round := 0; round < 50; round++ {
				if n, err := relay.DispatchOnce(ctx); err != nil {
					errCh <- err
					return
				} else if n == 0 {
					return
				}
			}
		}(r)
	}
	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("relay error: %v", err)
	}
	var sent, inFlight int
	_ = db.Get(&sent, `SELECT COUNT(*) FROM outbox_event WHERE topic = ? AND status = ?`, topic, model.OutboxStatusSent)
	_ = db.Get(&inFlight, `SELECT COUNT(*) FROM outbox_event WHERE topic = ? AND status = ?`, topic, model.OutboxStatusInFlight)
	if sent != 21 || inFlight != 0 {
		t.Fatalf("want 21 SENT and 0 IN_FLIGHT, got sent=%d inFlight=%d", sent, inFlight)
	}
}

func TestChaos_DualTimeoutScanners_20ExpiredOrders(t *testing.T) {
	cfg, db := openChaosDB(t)
	tag := time.Now().UnixNano()
	skuID := mustExec(t, db, `INSERT INTO product_sku (merchant_id, title, price_fen, status) VALUES (?, 'chaos-sku', 1000, 'ON_SALE')`, uint64(tag%1_000_000_000)+1)
	mustExec(t, db, `INSERT INTO sku_inventory (sku_id, total_stock, available, reserved, sold) VALUES (?, 20, 0, 20, 0)`, skuID)
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM trade_order WHERE sku_id = ?`, skuID)
		_, _ = db.Exec(`DELETE FROM sku_inventory WHERE sku_id = ?`, skuID)
		_, _ = db.Exec(`DELETE FROM product_sku WHERE id = ?`, skuID)
	})
	reqHash := strings.Repeat("a", 64)
	for i := 0; i < 20; i++ {
		mustExec(t, db, `INSERT INTO trade_order (order_no, user_id, merchant_id, sku_id, sku_title_snapshot, unit_price_fen, quantity, total_amount_fen, status, idempotency_key, request_hash, expires_at) VALUES (?, ?, 1, ?, 'chaos-sku', 1000, 1, 1000, 'PENDING_PAYMENT', ?, ?, '2000-01-01 00:00:00.000')`,
			fmt.Sprintf("CH-%d-%02d", tag, i), uint64(i+1), skuID, fmt.Sprintf("ik-%d-%02d", tag, i), reqHash)
	}
	cfg.TimeoutBatchSize = 100
	svc := order.NewService(db, cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	start, errCh := make(chan struct{}), make(chan error, 2)
	var wg sync.WaitGroup
	for _, sc := range []*jobs.TimeoutScanner{jobs.NewTimeoutScanner(db, svc, cfg), jobs.NewTimeoutScanner(db, svc, cfg)} {
		wg.Add(1)
		go func(s *jobs.TimeoutScanner) {
			defer wg.Done()
			<-start
			if _, err := s.ScanOnce(ctx); err != nil {
				errCh <- err
			}
		}(sc)
	}
	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("scanner error: %v", err)
	}
	var canceled int
	var inv struct{ Available, Reserved int }
	_ = db.Get(&canceled, `SELECT COUNT(*) FROM trade_order WHERE sku_id = ? AND status = 'CANCELED'`, skuID)
	if err := db.Get(&inv, `SELECT available, reserved FROM sku_inventory WHERE sku_id = ?`, skuID); err != nil || canceled != 20 || inv.Available != 20 || inv.Reserved != 0 {
		t.Fatalf("want canceled=20 available=20 reserved=0 (err=%v), got canceled=%d available=%d reserved=%d", err, canceled, inv.Available, inv.Reserved)
	}
}

func TestChaos_KafkaPoisonPill_And_DeadMerchantIsolation(t *testing.T) {
	cfg, db := openChaosDB(t)
	prod, err := store.NewKafkaProducer(cfg.KafkaBrokers)
	if err != nil {
		t.Fatalf("kafka producer: %v", err)
	}
	t.Cleanup(prod.Close)

	tag := time.Now().UnixNano()
	var badHits, goodHits atomic.Int32
	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		badHits.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	goodSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { goodHits.Add(1); w.WriteHeader(http.StatusOK) }))
	defer badSrv.Close()
	defer goodSrv.Close()
	badMID, goodMID := insertChaosMerchant(t, db, uint64(tag), badSrv.URL), insertChaosMerchant(t, db, uint64(tag+1), goodSrv.URL)
	topic, badEvt, goodEvt := fmt.Sprintf("gotrade.qa.poison.%d", tag), fmt.Sprintf("cp-bad-%d", tag), fmt.Sprintf("cp-good-%d", tag)
	badRaw, _ := json.Marshal(model.PaymentSucceededPayload{EventID: badEvt, OrderID: 101, MerchantID: badMID, TotalAmountFen: 100})
	goodRaw, _ := json.Marshal(model.PaymentSucceededPayload{EventID: goodEvt, OrderID: 102, MerchantID: goodMID, TotalAmountFen: 100})

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pub := mq.NewKafkaPublisher(prod)
	for i, msg := range [][]byte{[]byte("<<<CORRUPT>>>"), badRaw, goodRaw} {
		if err := pub.Publish(ctx, topic, fmt.Sprintf("k%d", i), msg); err != nil {
			t.Fatalf("publish %d: %v", i, err)
		}
	}
	cfg.KafkaPaymentTopic, cfg.KafkaConsumerGroup = topic, fmt.Sprintf("gotrade-qa-poison-%d", tag)
	cfg.WebhookMaxRetries, cfg.WebhookHTTPTimeout = 2, 500*time.Millisecond
	consumer, err := mq.NewWebhookConsumer(db, cfg)
	if err != nil {
		t.Fatalf("new consumer: %v", err)
	}
	defer consumer.Close()
	runCtx, stopRun := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); consumer.Run(runCtx) }()

	var badStatus, goodStatus string
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		_ = db.Get(&badStatus, `SELECT status FROM merchant_webhook_delivery WHERE event_id = ? AND merchant_id = ?`, badEvt, badMID)
		_ = db.Get(&goodStatus, `SELECT status FROM merchant_webhook_delivery WHERE event_id = ? AND merchant_id = ?`, goodEvt, goodMID)
		if badStatus == model.DeliveryStatusDead && goodStatus == model.DeliveryStatusSucceeded {
			break
		}
	}
	stopRun()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("webhook consumer hung on shutdown")
	}
	if badStatus != model.DeliveryStatusDead || goodStatus != model.DeliveryStatusSucceeded || badHits.Load() != 3 || goodHits.Load() != 1 {
		t.Fatalf("want bad=DEAD(3) good=SUCCEEDED(1), got bad=%q(%d) good=%q(%d)", badStatus, badHits.Load(), goodStatus, goodHits.Load())
	}
}

func TestChaos_SlowTimeoutAndRedirectWebhook(t *testing.T) {
	cfg, db := openChaosDB(t)
	cfg.WebhookMaxRetries, cfg.WebhookHTTPTimeout = 1, 200*time.Millisecond
	consumer, err := mq.NewWebhookConsumer(db, cfg)
	if err != nil {
		t.Fatalf("new consumer: %v", err)
	}
	defer consumer.Close()
	tag := time.Now().UnixNano()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var slowHits, targetHits atomic.Int32
	var targetMethod atomic.Value
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		slowHits.Add(1)
		select {
		case <-time.After(time.Second):
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusOK)
	}))
	targetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHits.Add(1)
		targetMethod.Store(r.Method)
		w.WriteHeader(http.StatusOK)
	}))
	redirSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, targetSrv.URL, http.StatusFound) }))
	defer slowSrv.Close()
	defer targetSrv.Close()
	defer redirSrv.Close()

	slowMID, slowEvt := insertChaosMerchant(t, db, uint64(tag), slowSrv.URL), fmt.Sprintf("cs-slow-%d", tag)
	slowRaw, _ := json.Marshal(model.PaymentSucceededPayload{EventID: slowEvt, OrderID: 201, MerchantID: slowMID, TotalAmountFen: 100})
	if err := consumer.ProcessMessage(ctx, slowRaw); err != nil {
		t.Fatalf("slow ProcessMessage: %v", err)
	}
	var slowRow struct {
		Status   string
		Attempts int
	}
	if err := db.Get(&slowRow, `SELECT status, attempts FROM merchant_webhook_delivery WHERE event_id = ? AND merchant_id = ?`, slowEvt, slowMID); err != nil || slowRow.Status != model.DeliveryStatusDead || slowRow.Attempts != 2 || slowHits.Load() != 2 {
		t.Fatalf("want DEAD attempts=2 hits=2 (err=%v), got status=%q attempts=%d hits=%d", err, slowRow.Status, slowRow.Attempts, slowHits.Load())
	}

	redirMID, redirEvt := insertChaosMerchant(t, db, uint64(tag+1), redirSrv.URL), fmt.Sprintf("cs-302-%d", tag)
	redirRaw, _ := json.Marshal(model.PaymentSucceededPayload{EventID: redirEvt, OrderID: 202, MerchantID: redirMID, TotalAmountFen: 100})
	if err := consumer.ProcessMessage(ctx, redirRaw); err != nil {
		t.Fatalf("redirect ProcessMessage: %v", err)
	}
	var redirStatus string
	if err := db.Get(&redirStatus, `SELECT status FROM merchant_webhook_delivery WHERE event_id = ? AND merchant_id = ?`, redirEvt, redirMID); err != nil {
		t.Fatalf("query redirect delivery status: %v", err)
	}
	if targetHits.Load() != 0 {
		t.Fatalf("HTTP 302 redirect MUST NOT be followed: method=%v targetHits=%d deliveryStatus=%s", targetMethod.Load(), targetHits.Load(), redirStatus)
	}
	if redirStatus == model.DeliveryStatusSucceeded || redirStatus != model.DeliveryStatusDead {
		t.Fatalf("redirect delivery want DEAD (not SUCCEEDED), got %q", redirStatus)
	}
}

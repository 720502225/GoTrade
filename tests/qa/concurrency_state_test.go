package qa

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/jmoiron/sqlx"

	"gotrade/internal/config"
	"gotrade/internal/model"
	"gotrade/internal/order"
	"gotrade/internal/payment"
	"gotrade/internal/store"
)

func qa2Setup(t *testing.T, expireDur time.Duration) (*sqlx.DB, *order.Service, *payment.Service, uint64) {
	t.Helper()
	cfg := config.Load()
	if expireDur > 0 {
		cfg.OrderExpireDuration = expireDur
	}
	db, err := store.NewMySQL(cfg.MySQLDSN)
	if err != nil {
		t.Fatalf("connect mysql: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db, order.NewService(db, cfg), payment.NewService(db, cfg), uint64(800000000 + time.Now().UnixNano()%100000000)
}

func qa2SeedSKU(t *testing.T, db *sqlx.DB, priceFen int64, stock int, status, mode string, start, end *time.Time) uint64 {
	t.Helper()
	res, err := db.Exec(
		`INSERT INTO product_sku (merchant_id, title, price_fen, status, sale_mode, sale_start_at, sale_end_at) VALUES (?,?,?,?,?,?,?)`,
		uint64(990002), fmt.Sprintf("qa2-%d", time.Now().UnixNano()), priceFen, status, mode, start, end,
	)
	if err != nil {
		t.Fatalf("seed sku: %v", err)
	}
	id, _ := res.LastInsertId()
	if _, err := db.Exec(`INSERT INTO sku_inventory (sku_id, total_stock, available, reserved, sold) VALUES (?,?,?,0,0)`, id, stock, stock); err != nil {
		t.Fatalf("seed inventory: %v", err)
	}
	t.Cleanup(func() {
		_, _ = db.Exec(`DELETE FROM refund_record WHERE order_id IN (SELECT id FROM trade_order WHERE sku_id = ?)`, id)
		_, _ = db.Exec(`DELETE FROM payment_record WHERE order_id IN (SELECT id FROM trade_order WHERE sku_id = ?)`, id)
		_, _ = db.Exec(`DELETE FROM outbox_event WHERE aggregate_type = 'ORDER' AND aggregate_id IN (SELECT id FROM trade_order WHERE sku_id = ?)`, id)
		_, _ = db.Exec(`DELETE FROM trade_order WHERE sku_id = ?`, id)
		_, _ = db.Exec(`DELETE FROM sku_inventory WHERE sku_id = ?`, id)
		_, _ = db.Exec(`DELETE FROM product_sku WHERE id = ?`, id)
	})
	return uint64(id)
}

func qa2Order(t *testing.T, svc *order.Service, buyerID, skuID uint64, priceFen int64, key string) *model.TradeOrder {
	t.Helper()
	res, err := svc.CreateOrder(context.Background(), buyerID, order.CreateOrderRequest{
		SKUID: skuID, Quantity: 1, ExpectedUnitPriceFen: priceFen, IdempotencyKey: key,
	})
	if err != nil {
		t.Fatalf("create order (%s): %v", key, err)
	}
	return res.Order
}

func qa2Inv(t *testing.T, db *sqlx.DB, skuID uint64) (total, avail, resv, sold int) {
	t.Helper()
	if err := db.QueryRow(`SELECT total_stock, available, reserved, sold FROM sku_inventory WHERE sku_id = ?`, skuID).Scan(&total, &avail, &resv, &sold); err != nil {
		t.Fatalf("query inventory: %v", err)
	}
	if total != avail+resv+sold || avail < 0 || resv < 0 || sold < 0 {
		t.Fatalf("inventory invariant broken sku=%d: total=%d avail=%d resv=%d sold=%d", skuID, total, avail, resv, sold)
	}
	return
}

func TestQA_ConcurrentCreatePayment_20Goroutines(t *testing.T) {
	ctx := context.Background()
	db, ordSvc, paySvc, buyerID := qa2Setup(t, 0)
	skuID := qa2SeedSKU(t, db, 1000, 5, "ON_SALE", "NORMAL", nil, nil)
	ord := qa2Order(t, ordSvc, buyerID, skuID, 1000, fmt.Sprintf("qa2-cp-%d", time.Now().UnixNano()))

	const workers = 20
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs, nos := make([]error, workers), make([]string, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			pr, err := paySvc.CreatePayment(ctx, buyerID, ord.ID)
			errs[idx] = err
			if pr != nil {
				nos[idx] = pr.PaymentNo
			}
		}(i)
	}
	close(start)
	wg.Wait()

	var activeCnt int
	if err := db.Get(&activeCnt, `SELECT COUNT(*) FROM payment_record WHERE order_id = ? AND status IN ('INIT','PAYING')`, ord.ID); err != nil {
		t.Fatalf("count active payments: %v", err)
	}
	if activeCnt > 1 || activeCnt == 0 {
		t.Fatalf("expected 1 active payment_record, got %d", activeCnt)
	}
	first := ""
	for i := 0; i < workers; i++ {
		if errs[i] != nil {
			t.Errorf("worker %d CreatePayment err: %v", i, errs[i])
		} else if first == "" {
			first = nos[i]
		} else if nos[i] != first {
			t.Errorf("worker %d got mismatched payment_no %s vs %s", i, nos[i], first)
		}
	}
}

func TestQA_PaymentRetryAndDualCallback_AndDuplicateGatewayTradeNo(t *testing.T) {
	ctx := context.Background()
	db, ordSvc, paySvc, buyerID := qa2Setup(t, 0)
	skuID := qa2SeedSKU(t, db, 2500, 5, "ON_SALE", "NORMAL", nil, nil)
	ts := time.Now().UnixNano()

	o1 := qa2Order(t, ordSvc, buyerID, skuID, 2500, fmt.Sprintf("qa2-r1-%d", ts))
	p1, err := paySvc.CreatePayment(ctx, buyerID, o1.ID)
	if err != nil {
		t.Fatalf("create p1: %v", err)
	}
	gwP1 := fmt.Sprintf("GW-P1-%d", ts)
	if _, err := paySvc.HandleCallback(ctx, payment.CallbackRequest{
		PaymentNo: p1.PaymentNo, GatewayTradeNo: gwP1, AmountFen: 2500, Status: model.PaymentStatusFailed,
	}); err != nil {
		t.Fatalf("fail p1: %v", err)
	}
	p2, err := paySvc.CreatePayment(ctx, buyerID, o1.ID)
	if err != nil || p2.PaymentNo == p1.PaymentNo {
		t.Fatalf("create retry p2 failed/reused: p2=%+v err=%v", p2, err)
	}
	gwWin := fmt.Sprintf("GW-WIN-%d", ts)
	if res, err := paySvc.HandleCallback(ctx, payment.CallbackRequest{
		PaymentNo: p2.PaymentNo, GatewayTradeNo: gwWin, AmountFen: 2500, Status: model.PaymentStatusSucceeded,
	}); err != nil || res.OrderStatus != model.OrderStatusPaid {
		t.Fatalf("succeed p2: res=%+v err=%v", res, err)
	}
	if _, _, _, sold := qa2Inv(t, db, skuID); sold != 1 {
		t.Fatalf("want sold=1 after p2, got %d", sold)
	}
	if res, err := paySvc.HandleCallback(ctx, payment.CallbackRequest{
		PaymentNo: p1.PaymentNo, GatewayTradeNo: gwP1, AmountFen: 2500, Status: model.PaymentStatusSucceeded,
	}); err != nil || res.LatePaymentRefund == nil {
		t.Fatalf("delayed succeed p1 want LATE_PAYMENT refund: res=%+v err=%v", res, err)
	}
	if _, _, _, sold := qa2Inv(t, db, skuID); sold != 1 {
		t.Fatalf("sold corrupted after delayed callback: got %d, want 1", sold)
	}
	var reason string
	if err := db.Get(&reason, `SELECT reason FROM refund_record WHERE payment_record_id = ?`, p1.ID); err != nil || reason != model.RefundReasonLatePayment {
		t.Fatalf("want refund_record reason=LATE_PAYMENT, got %q err=%v", reason, err)
	}

	o2 := qa2Order(t, ordSvc, buyerID, skuID, 2500, fmt.Sprintf("qa2-r2-%d", ts))
	p3, err := paySvc.CreatePayment(ctx, buyerID, o2.ID)
	if err != nil {
		t.Fatalf("create p3: %v", err)
	}
	if _, err := paySvc.HandleCallback(ctx, payment.CallbackRequest{
		PaymentNo: p3.PaymentNo, GatewayTradeNo: gwWin, AmountFen: 2500, Status: model.PaymentStatusSucceeded,
	}); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("want ErrConflict on duplicate gatewayTradeNo, got %v", err)
	}
	if got, err := ordSvc.GetOrder(ctx, buyerID, o2.ID); err != nil || got.Status != model.OrderStatusPendingPayment {
		t.Fatalf("order 2 corrupted after duplicate gatewayTradeNo: ord=%+v err=%v", got, err)
	}
}

func TestQA_BalancedPaymentVsCancelRace_40Rounds(t *testing.T) {
	ctx := context.Background()
	db, ordSvc, paySvc, buyerID := qa2Setup(t, 0)
	const rounds = 40
	skuID := qa2SeedSKU(t, db, 1200, rounds+5, "ON_SALE", "NORMAL", nil, nil)
	paidCount, canceledCount := 0, 0
	for i := 0; i < rounds; i++ {
		ord := qa2Order(t, ordSvc, buyerID, skuID, 1200, fmt.Sprintf("qa2-race-%d-%d", time.Now().UnixNano(), i))
		pr, err := paySvc.CreatePayment(ctx, buyerID, ord.ID)
		if err != nil {
			t.Fatalf("round %d create payment: %v", i, err)
		}
		dPay, dCancel := time.Duration(rand.Intn(5))*time.Millisecond, time.Duration(rand.Intn(5))*time.Millisecond
		start := make(chan struct{})
		var wg sync.WaitGroup
		var payRes *payment.CallbackResult
		var payErr, cancelErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			time.Sleep(dPay)
			payRes, payErr = paySvc.HandleCallback(ctx, payment.CallbackRequest{
				PaymentNo: pr.PaymentNo, GatewayTradeNo: fmt.Sprintf("GW-R-%d-%d", ord.ID, i), AmountFen: 1200, Status: model.PaymentStatusSucceeded,
			})
		}()
		go func() {
			defer wg.Done()
			<-start
			time.Sleep(dCancel)
			_, cancelErr = ordSvc.CancelOrder(ctx, buyerID, ord.ID, model.CancelReasonUser)
		}()
		close(start)
		wg.Wait()
		if payErr != nil {
			t.Fatalf("round %d HandleCallback err: %v", i, payErr)
		}
		finalOrd, err := ordSvc.GetOrder(ctx, buyerID, ord.ID)
		if err != nil {
			t.Fatalf("round %d get order: %v", i, err)
		}
		switch finalOrd.Status {
		case model.OrderStatusPaid:
			paidCount++
			if !errors.Is(cancelErr, model.ErrInvalidState) {
				t.Fatalf("round %d order PAID but CancelOrder err=%v (possible resurrection/deadlock)", i, cancelErr)
			}
		case model.OrderStatusCanceled:
			canceledCount++
			if cancelErr != nil || payRes == nil || payRes.LatePaymentRefund == nil {
				t.Fatalf("round %d CANCELED inconsistency: cancelErr=%v payRes=%+v", i, cancelErr, payRes)
			}
		default:
			t.Fatalf("round %d unexpected final status: %s", i, finalOrd.Status)
		}
		if _, _, resv, sold := qa2Inv(t, db, skuID); resv != 0 || sold != paidCount {
			t.Fatalf("round %d inventory drift: resv=%d sold=%d paidCount=%d", i, resv, sold, paidCount)
		}
	}
	t.Logf("BalancedRace %d rounds: paidCount=%d canceledCount=%d", rounds, paidCount, canceledCount)
	if paidCount == 0 || canceledCount == 0 {
		t.Fatalf("race did not exercise both paths: paid=%d canceled=%d", paidCount, canceledCount)
	}
}

func TestQA_ExpiredOrderAndFlashWindowAndAmountTamper(t *testing.T) {
	ctx := context.Background()
	db, ordSvc, paySvc, buyerID := qa2Setup(t, time.Second)
	ts := time.Now().UnixNano()
	skuOK := qa2SeedSKU(t, db, 1500, 10, "ON_SALE", "NORMAL", nil, nil)

	oExp1 := qa2Order(t, ordSvc, buyerID, skuOK, 1500, fmt.Sprintf("qa2-e1-%d", ts))
	oExp2 := qa2Order(t, ordSvc, buyerID, skuOK, 1500, fmt.Sprintf("qa2-e2-%d", ts))
	pExp2, err := paySvc.CreatePayment(ctx, buyerID, oExp2.ID)
	if err != nil {
		t.Fatalf("create payment before expiry: %v", err)
	}
	time.Sleep(1200 * time.Millisecond)

	if _, err := paySvc.CreatePayment(ctx, buyerID, oExp1.ID); !errors.Is(err, model.ErrInvalidState) {
		t.Fatalf("expired CreatePayment want ErrInvalidState, got %v", err)
	}
	cbExp, err := paySvc.HandleCallback(ctx, payment.CallbackRequest{
		PaymentNo: pExp2.PaymentNo, GatewayTradeNo: fmt.Sprintf("GW-EXP-%d", ts), AmountFen: 1500, Status: model.PaymentStatusSucceeded,
	})
	t.Logf("expired-but-unscanned HandleCallback(SUCCEEDED): err=%v res=%+v", err, cbExp)
	qa2Inv(t, db, skuOK)

	now := time.Now().UTC()
	fStart, fEnd, pStart, pEnd := now.Add(time.Hour), now.Add(2*time.Hour), now.Add(-2*time.Hour), now.Add(-time.Hour)
	badSKUs := []struct {
		name, status, mode string
		start, end         *time.Time
	}{
		{"DRAFT", "DRAFT", "NORMAL", nil, nil},
		{"OFF_SALE", "OFF_SALE", "NORMAL", nil, nil},
		{"FLASH_BEFORE", "ON_SALE", "FLASH", &fStart, &fEnd},
		{"FLASH_AFTER", "ON_SALE", "FLASH", &pStart, &pEnd},
	}
	for i, tc := range badSKUs {
		id := qa2SeedSKU(t, db, 1500, 5, tc.status, tc.mode, tc.start, tc.end)
		if _, err := ordSvc.CreateOrder(ctx, buyerID, order.CreateOrderRequest{
			SKUID: id, Quantity: 1, ExpectedUnitPriceFen: 1500, IdempotencyKey: fmt.Sprintf("qa2-bad-%d-%d", ts, i),
		}); !errors.Is(err, model.ErrSaleNotActive) {
			t.Errorf("%s want ErrSaleNotActive, got %v", tc.name, err)
		}
	}

	cfgLong := config.Load()
	cfgLong.OrderExpireDuration = 5 * time.Minute
	ordSvcLong := order.NewService(db, cfgLong)
	oPaid := qa2Order(t, ordSvcLong, buyerID, skuOK, 1500, fmt.Sprintf("qa2-paid-%d", ts))
	pPaid, err := paySvc.CreatePayment(ctx, buyerID, oPaid.ID)
	if err != nil {
		t.Fatalf("create pPaid: %v", err)
	}
	if _, err := paySvc.HandleCallback(ctx, payment.CallbackRequest{
		PaymentNo: pPaid.PaymentNo, GatewayTradeNo: fmt.Sprintf("GW-TAMPER-%d", ts), AmountFen: 1499, Status: model.PaymentStatusSucceeded,
	}); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("amountFen-1 tamper want ErrConflict, got %v", err)
	}
	if res, err := paySvc.HandleCallback(ctx, payment.CallbackRequest{
		PaymentNo: pPaid.PaymentNo, GatewayTradeNo: fmt.Sprintf("GW-PAID-%d", ts), AmountFen: 1500, Status: model.PaymentStatusSucceeded,
	}); err != nil || res.OrderStatus != model.OrderStatusPaid {
		t.Fatalf("pay oPaid: res=%+v err=%v", res, err)
	}
	if _, err := ordSvcLong.CancelOrder(ctx, buyerID, oPaid.ID, model.CancelReasonUser); !errors.Is(err, model.ErrInvalidState) {
		t.Fatalf("cancel PAID order want ErrInvalidState, got %v", err)
	}
	qa2Inv(t, db, skuOK)
}

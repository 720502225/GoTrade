package payment

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/jmoiron/sqlx"

	"gotrade/internal/config"
	"gotrade/internal/model"
)

const (
	defaultKafkaPaymentTopic  = "gotrade.payment.succeeded"
	defaultWebhookHTTPTimeout = 2 * time.Second
	maxGatewayTradeNoLen      = 80
	maxDeadlockRetries        = 3

	tradeOrderColumns = `id, order_no, user_id, merchant_id, sku_id, sku_title_snapshot,
		unit_price_fen, quantity, total_amount_fen, status, idempotency_key,
		request_hash, expires_at, paid_at, canceled_at, cancel_reason,
		created_at, updated_at`

	paymentRecordColumns = `id, order_id, payment_no, amount_fen, status, gateway_trade_no,
		succeeded_at, created_at, updated_at`

	refundRecordColumns = `id, order_id, payment_record_id, refund_no, amount_fen, reason,
		status, finished_at, created_at, updated_at`
)

// CallbackRequest represents the signed payment gateway callback payload.
type CallbackRequest struct {
	PaymentNo      string `json:"paymentNo"`
	GatewayTradeNo string `json:"gatewayTradeNo"`
	AmountFen      int64  `json:"amountFen"`
	Status         string `json:"status"`
}

// CallbackResult describes the transactional outcome of processing a payment callback.
type CallbackResult struct {
	OrderStatus       string              `json:"orderStatus"`
	PaymentStatus     string              `json:"paymentStatus"`
	Idempotent        bool                `json:"idempotent"`
	LatePaymentRefund *model.RefundRecord `json:"latePaymentRefund,omitempty"`
	OutboxEventID     string              `json:"outboxEventId,omitempty"`
}

// Service manages payment attempts, signed payment callbacks, outbox emission,
// and late-payment refund compensation.
type Service struct {
	db         *sqlx.DB
	cfg        config.Config
	httpClient *http.Client
}

// NewService constructs a new payment Service.
func NewService(db *sqlx.DB, cfg config.Config) *Service {
	return &Service{
		db:         db,
		cfg:        cfg,
		httpClient: newWebhookHTTPClient(cfg.WebhookHTTPTimeout),
	}
}

func newWebhookHTTPClient(timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = defaultWebhookHTTPTimeout
	}
	return &http.Client{
		Timeout: timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// SignPayload returns the lowercase hex-encoded HMAC-SHA256 signature of body using secret.
func SignPayload(secret string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	return hex.EncodeToString(mac.Sum(nil))
}

// VerifySignature verifies a hex-encoded HMAC-SHA256 signature in constant time using hmac.Equal.
func VerifySignature(secret string, body []byte, sig string) bool {
	sig = strings.TrimSpace(sig)
	if sig == "" {
		return false
	}
	provided, err := hex.DecodeString(sig)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(body)
	expected := mac.Sum(nil)
	return hmac.Equal(provided, expected)
}

// CreatePayment initiates a payment attempt for an ownership-scoped PENDING_PAYMENT order.
// If an INIT or PAYING payment attempt already exists for the order, it is returned idempotently.
// If previous attempts are FAILED or CLOSED, a new PAYING attempt is inserted.
func (s *Service) CreatePayment(ctx context.Context, userID, orderID uint64) (*model.PaymentRecord, error) {
	if userID == 0 {
		return nil, fmt.Errorf("%w: invalid user id", model.ErrUnauthorized)
	}
	if orderID == 0 {
		return nil, fmt.Errorf("%w: order not found", model.ErrNotFound)
	}

	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin create payment tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	var ord model.TradeOrder
	const lockOrderQ = `SELECT ` + tradeOrderColumns + ` FROM trade_order WHERE id = ? AND user_id = ? FOR UPDATE`
	if err := tx.GetContext(ctx, &ord, lockOrderQ, orderID, userID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: order not found", model.ErrNotFound)
		}
		return nil, fmt.Errorf("lock order for payment: %w", err)
	}

	nowUTC := time.Now().UTC()
	if ord.Status != model.OrderStatusPendingPayment {
		return nil, fmt.Errorf("%w: order status is %s", model.ErrInvalidState, ord.Status)
	}
	if !ord.ExpiresAt.UTC().After(nowUTC) {
		return nil, fmt.Errorf("%w: order has expired", model.ErrInvalidState)
	}

	var existing model.PaymentRecord
	const selectActiveQ = `
		SELECT ` + paymentRecordColumns + `
		FROM payment_record
		WHERE order_id = ? AND status IN (?, ?)
		ORDER BY id DESC
		LIMIT 1`
	err = tx.GetContext(ctx, &existing, selectActiveQ, ord.ID, model.PaymentStatusInit, model.PaymentStatusPaying)
	if err == nil {
		return &existing, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("query active payment record: %w", err)
	}

	paymentNo, err := generatePrefixedNo("PAY", nowUTC)
	if err != nil {
		return nil, fmt.Errorf("generate payment number: %w", err)
	}

	const insertPaymentQ = `
		INSERT INTO payment_record (order_id, payment_no, amount_fen, status)
		VALUES (?, ?, ?, ?)`
	res, err := tx.ExecContext(ctx, insertPaymentQ, ord.ID, paymentNo, ord.TotalAmountFen, model.PaymentStatusPaying)
	if err != nil {
		return nil, fmt.Errorf("insert payment_record: %w", err)
	}

	lastID, err := res.LastInsertId()
	if err != nil {
		return nil, fmt.Errorf("read inserted payment id: %w", err)
	}

	var created model.PaymentRecord
	const selectCreatedQ = `SELECT ` + paymentRecordColumns + ` FROM payment_record WHERE id = ?`
	if err := tx.GetContext(ctx, &created, selectCreatedQ, lastID); err != nil {
		return nil, fmt.Errorf("load created payment_record: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit create payment tx: %w", err)
	}
	return &created, nil
}

// GetLatestPayment returns the most recent payment_record for an ownership-scoped order.
func (s *Service) GetLatestPayment(ctx context.Context, userID, orderID uint64) (*model.PaymentRecord, error) {
	if userID == 0 {
		return nil, fmt.Errorf("%w: invalid user id", model.ErrUnauthorized)
	}
	if orderID == 0 {
		return nil, fmt.Errorf("%w: payment record not found", model.ErrNotFound)
	}

	var pr model.PaymentRecord
	const q = `
		SELECT p.id, p.order_id, p.payment_no, p.amount_fen, p.status,
		       p.gateway_trade_no, p.succeeded_at, p.created_at, p.updated_at
		FROM payment_record p
		INNER JOIN trade_order o ON o.id = p.order_id
		WHERE o.id = ? AND o.user_id = ?
		ORDER BY p.id DESC
		LIMIT 1`
	if err := s.db.GetContext(ctx, &pr, q, orderID, userID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: payment record not found", model.ErrNotFound)
		}
		return nil, fmt.Errorf("query latest payment_record: %w", err)
	}
	return &pr, nil
}

// GetOrderRefund returns the refund_record for an ownership-scoped order, if any.
func (s *Service) GetOrderRefund(ctx context.Context, userID, orderID uint64) (*model.RefundRecord, error) {
	if userID == 0 {
		return nil, fmt.Errorf("%w: invalid user id", model.ErrUnauthorized)
	}
	if orderID == 0 {
		return nil, fmt.Errorf("%w: refund record not found", model.ErrNotFound)
	}

	var rr model.RefundRecord
	const q = `
		SELECT r.id, r.order_id, r.payment_record_id, r.refund_no, r.amount_fen,
		       r.reason, r.status, r.finished_at, r.created_at, r.updated_at
		FROM refund_record r
		INNER JOIN trade_order o ON o.id = r.order_id
		WHERE o.id = ? AND o.user_id = ?
		ORDER BY r.id DESC
		LIMIT 1`
	if err := s.db.GetContext(ctx, &rr, q, orderID, userID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: refund record not found", model.ErrNotFound)
		}
		return nil, fmt.Errorf("query order refund_record: %w", err)
	}
	return &rr, nil
}

// HandleCallback processes an authenticated payment gateway callback atomically in a single
// MySQL transaction, handling idempotent replays, inventory commit + outbox insertion, and
// late-payment / duplicate-payment refund compensation.
func (s *Service) HandleCallback(ctx context.Context, req CallbackRequest) (*CallbackResult, error) {
	req, err := normalizeCallbackRequest(req)
	if err != nil {
		return nil, err
	}

	var lastErr error
	for attempt := 0; attempt < maxDeadlockRetries; attempt++ {
		res, syncHook, err := s.handleCallbackTx(ctx, req)
		if err == nil {
			if syncHook != nil {
				s.postSyncWebhookForBench(ctx, syncHook.merchantID, syncHook.eventID, syncHook.payload)
			}
			return res, nil
		}
		if !isDeadlockErr(err) || ctx.Err() != nil {
			return nil, err
		}
		lastErr = err
	}
	return nil, lastErr
}

type syncWebhookTask struct {
	merchantID uint64
	eventID    string
	payload    []byte
}

func (s *Service) handleCallbackTx(ctx context.Context, req CallbackRequest) (*CallbackResult, *syncWebhookTask, error) {
	// Resolve immutable order_id first so the transaction acquires row locks in the same
	// order as order cancellation (trade_order -> payment_record -> sku_inventory),
	// avoiding InnoDB deadlocks during timeout-cancel vs payment-callback races.
	var orderID uint64
	const lookupOrderIDQ = `SELECT order_id FROM payment_record WHERE payment_no = ?`
	if err := s.db.GetContext(ctx, &orderID, lookupOrderIDQ, req.PaymentNo); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil, fmt.Errorf("%w: payment record not found", model.ErrNotFound)
		}
		return nil, nil, fmt.Errorf("lookup payment order_id: %w", err)
	}

	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return nil, nil, fmt.Errorf("begin payment callback tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	var ord model.TradeOrder
	const lockOrderQ = `SELECT ` + tradeOrderColumns + ` FROM trade_order WHERE id = ? FOR UPDATE`
	if err := tx.GetContext(ctx, &ord, lockOrderQ, orderID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil, fmt.Errorf("%w: order not found", model.ErrNotFound)
		}
		return nil, nil, fmt.Errorf("lock trade_order: %w", err)
	}

	var pr model.PaymentRecord
	const lockPaymentQ = `SELECT ` + paymentRecordColumns + ` FROM payment_record WHERE payment_no = ? FOR UPDATE`
	if err := tx.GetContext(ctx, &pr, lockPaymentQ, req.PaymentNo); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil, fmt.Errorf("%w: payment record not found", model.ErrNotFound)
		}
		return nil, nil, fmt.Errorf("lock payment_record: %w", err)
	}

	if req.AmountFen != pr.AmountFen || req.AmountFen != ord.TotalAmountFen {
		return nil, nil, fmt.Errorf("%w: callback amount %d does not match payment %d / order %d",
			model.ErrConflict, req.AmountFen, pr.AmountFen, ord.TotalAmountFen)
	}

	// Idempotent replay for an already-succeeded payment record.
	if pr.Status == model.PaymentStatusSucceeded {
		if req.Status != model.PaymentStatusSucceeded {
			return nil, nil, fmt.Errorf("%w: payment %s already succeeded, cannot apply status %s", model.ErrConflict, pr.PaymentNo, req.Status)
		}
		if pr.GatewayTradeNo != nil && *pr.GatewayTradeNo != "" && req.GatewayTradeNo != *pr.GatewayTradeNo {
			return nil, nil, fmt.Errorf("%w: payment %s already succeeded with different gatewayTradeNo", model.ErrConflict, pr.PaymentNo)
		}
		refund, err := loadRefundByPaymentIDTx(ctx, tx, pr.ID)
		if err != nil {
			return nil, nil, err
		}
		return &CallbackResult{
			OrderStatus:       ord.Status,
			PaymentStatus:     model.PaymentStatusSucceeded,
			Idempotent:        true,
			LatePaymentRefund: refund,
		}, nil, nil
	}

	if pr.GatewayTradeNo != nil && *pr.GatewayTradeNo != "" && req.GatewayTradeNo != "" && *pr.GatewayTradeNo != req.GatewayTradeNo {
		return nil, nil, fmt.Errorf("%w: payment %s already has a different gatewayTradeNo", model.ErrConflict, pr.PaymentNo)
	}

	var gwTradeNo sql.NullString
	if req.GatewayTradeNo != "" {
		gwTradeNo = sql.NullString{String: req.GatewayTradeNo, Valid: true}
	}

	if req.Status == model.PaymentStatusFailed {
		const failPaymentQ = `
			UPDATE payment_record
			SET status = ?, gateway_trade_no = COALESCE(NULLIF(gateway_trade_no, ''), ?)
			WHERE id = ? AND status IN (?, ?)`
		res, err := tx.ExecContext(
			ctx,
			failPaymentQ,
			model.PaymentStatusFailed,
			gwTradeNo,
			pr.ID,
			model.PaymentStatusInit,
			model.PaymentStatusPaying,
		)
		if err != nil {
			if isDuplicateKeyErr(err) {
				return nil, nil, fmt.Errorf("%w: gatewayTradeNo already used", model.ErrConflict)
			}
			return nil, nil, fmt.Errorf("mark payment_record failed: %w", err)
		}
		rowsAffected, err := res.RowsAffected()
		if err != nil {
			return nil, nil, fmt.Errorf("check failed payment rows: %w", err)
		}
		if err := tx.Commit(); err != nil {
			return nil, nil, fmt.Errorf("commit failed payment callback tx: %w", err)
		}
		if rowsAffected == 0 {
			return &CallbackResult{
				OrderStatus:   ord.Status,
				PaymentStatus: pr.Status,
				Idempotent:    true,
			}, nil, nil
		}
		return &CallbackResult{
			OrderStatus:   ord.Status,
			PaymentStatus: model.PaymentStatusFailed,
			Idempotent:    false,
		}, nil, nil
	}

	// req.Status == SUCCEEDED
	nowUTC := time.Now().UTC().Truncate(time.Millisecond)
	const succeedPaymentQ = `
		UPDATE payment_record
		SET status = ?, gateway_trade_no = COALESCE(NULLIF(gateway_trade_no, ''), ?), succeeded_at = ?
		WHERE id = ?`
	if _, err := tx.ExecContext(ctx, succeedPaymentQ, model.PaymentStatusSucceeded, gwTradeNo, nowUTC, pr.ID); err != nil {
		if isDuplicateKeyErr(err) {
			return nil, nil, fmt.Errorf("%w: gatewayTradeNo already used", model.ErrConflict)
		}
		return nil, nil, fmt.Errorf("mark payment_record succeeded: %w", err)
	}

	switch ord.Status {
	case model.OrderStatusPendingPayment:
		const markOrderPaidQ = `
			UPDATE trade_order
			SET status = ?, paid_at = ?
			WHERE id = ? AND status = ?`
		ordRes, err := tx.ExecContext(ctx, markOrderPaidQ, model.OrderStatusPaid, nowUTC, ord.ID, model.OrderStatusPendingPayment)
		if err != nil {
			return nil, nil, fmt.Errorf("update trade_order to paid: %w", err)
		}
		ordRows, err := ordRes.RowsAffected()
		if err != nil {
			return nil, nil, fmt.Errorf("check paid order rows: %w", err)
		}
		if ordRows != 1 {
			return nil, nil, fmt.Errorf("%w: expected 1 trade_order row updated to PAID, got %d", model.ErrConflict, ordRows)
		}

		const closeSiblingPaymentsQ = `
			UPDATE payment_record
			SET status = ?
			WHERE order_id = ? AND id <> ? AND status IN (?, ?)`
		if _, err := tx.ExecContext(
			ctx,
			closeSiblingPaymentsQ,
			model.PaymentStatusClosed,
			ord.ID,
			pr.ID,
			model.PaymentStatusInit,
			model.PaymentStatusPaying,
		); err != nil {
			return nil, nil, fmt.Errorf("close sibling payment_record rows: %w", err)
		}

		const commitInvQ = `
			UPDATE sku_inventory
			SET reserved = reserved - ?, sold = sold + ?
			WHERE sku_id = ? AND reserved >= ?`
		invRes, err := tx.ExecContext(ctx, commitInvQ, ord.Quantity, ord.Quantity, ord.SKUID, ord.Quantity)
		if err != nil {
			return nil, nil, fmt.Errorf("commit reserved sku_inventory to sold: %w", err)
		}
		invRows, err := invRes.RowsAffected()
		if err != nil {
			return nil, nil, fmt.Errorf("check committed inventory rows: %w", err)
		}
		if invRows != 1 {
			return nil, nil, fmt.Errorf("%w: expected 1 sku_inventory row updated for sku %d, got %d", model.ErrConflict, ord.SKUID, invRows)
		}

		eventID := uuid.NewString()
		payloadObj := model.PaymentSucceededPayload{
			EventID:        eventID,
			OrderID:        ord.ID,
			OrderNo:        ord.OrderNo,
			MerchantID:     ord.MerchantID,
			UserID:         ord.UserID,
			SKUID:          ord.SKUID,
			Quantity:       ord.Quantity,
			TotalAmountFen: ord.TotalAmountFen,
			PaymentNo:      pr.PaymentNo,
			GatewayTradeNo: req.GatewayTradeNo,
			PaidAt:         nowUTC,
		}
		payloadBytes, err := json.Marshal(payloadObj)
		if err != nil {
			return nil, nil, fmt.Errorf("marshal PaymentSucceededPayload: %w", err)
		}

		var syncHook *syncWebhookTask
		outboxEventID := ""
		if !s.cfg.SyncWebhookForBench {
			const insertOutboxQ = `
				INSERT INTO outbox_event (
					event_id, event_type, aggregate_type, aggregate_id,
					topic, payload, status, attempts, next_retry_at
				) VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?)`
			if _, err := tx.ExecContext(
				ctx,
				insertOutboxQ,
				eventID,
				model.EventTypePaymentSucceeded,
				model.AggregateTypeOrder,
				ord.ID,
				s.paymentTopic(),
				string(payloadBytes),
				model.OutboxStatusPending,
				nowUTC,
			); err != nil {
				return nil, nil, fmt.Errorf("insert outbox_event: %w", err)
			}
			outboxEventID = eventID
		} else {
			syncHook = &syncWebhookTask{
				merchantID: ord.MerchantID,
				eventID:    eventID,
				payload:    payloadBytes,
			}
		}

		if err := tx.Commit(); err != nil {
			return nil, nil, fmt.Errorf("commit paid payment callback tx: %w", err)
		}

		return &CallbackResult{
			OrderStatus:   model.OrderStatusPaid,
			PaymentStatus: model.PaymentStatusSucceeded,
			Idempotent:    false,
			OutboxEventID: outboxEventID,
		}, syncHook, nil

	case model.OrderStatusCanceled, model.OrderStatusPaid:
		// Case B (CANCELED -> never revert to PAID) and Case C (PAID -> duplicate payment attempt):
		// record a LATE_PAYMENT refund compensation atomically.
		refund, err := createOrLoadLatePaymentRefundTx(ctx, tx, ord.ID, pr.ID, pr.AmountFen, nowUTC)
		if err != nil {
			return nil, nil, err
		}
		if err := tx.Commit(); err != nil {
			return nil, nil, fmt.Errorf("commit late payment refund tx: %w", err)
		}
		return &CallbackResult{
			OrderStatus:       ord.Status,
			PaymentStatus:     model.PaymentStatusSucceeded,
			Idempotent:        false,
			LatePaymentRefund: refund,
		}, nil, nil

	default:
		return nil, nil, fmt.Errorf("%w: unexpected order status %s", model.ErrInvalidState, ord.Status)
	}
}

// DemoCompletePayment simulates a payment gateway callback in dev/test environments.
func (s *Service) DemoCompletePayment(ctx context.Context, userID uint64, paymentNo string, succeed bool) (*CallbackResult, error) {
	if userID == 0 {
		return nil, fmt.Errorf("%w: invalid user id", model.ErrUnauthorized)
	}
	paymentNo = strings.TrimSpace(paymentNo)
	if paymentNo == "" {
		return nil, fmt.Errorf("%w: paymentNo is required", model.ErrBadRequest)
	}

	var pr model.PaymentRecord
	const selectPaymentQ = `
		SELECT p.id, p.order_id, p.payment_no, p.amount_fen, p.status,
		       p.gateway_trade_no, p.succeeded_at, p.created_at, p.updated_at
		FROM payment_record p
		INNER JOIN trade_order o ON o.id = p.order_id
		WHERE p.payment_no = ? AND o.user_id = ?`
	if err := s.db.GetContext(ctx, &pr, selectPaymentQ, paymentNo, userID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: payment record not found", model.ErrNotFound)
		}
		return nil, fmt.Errorf("query payment_record for demo complete: %w", err)
	}

	gwTradeNo := "DEMO-" + pr.PaymentNo
	if pr.GatewayTradeNo != nil && strings.TrimSpace(*pr.GatewayTradeNo) != "" {
		gwTradeNo = strings.TrimSpace(*pr.GatewayTradeNo)
	}

	status := model.PaymentStatusFailed
	if succeed {
		status = model.PaymentStatusSucceeded
	}

	return s.HandleCallback(ctx, CallbackRequest{
		PaymentNo:      pr.PaymentNo,
		GatewayTradeNo: gwTradeNo,
		AmountFen:      pr.AmountFen,
		Status:         status,
	})
}

func (s *Service) postSyncWebhookForBench(ctx context.Context, merchantID uint64, eventID string, payload []byte) {
	var m struct {
		WebhookURL    string `db:"webhook_url"`
		WebhookSecret string `db:"webhook_secret"`
	}
	const selectMerchantQ = `SELECT webhook_url, webhook_secret FROM merchant WHERE id = ?`
	if err := s.db.GetContext(ctx, &m, selectMerchantQ, merchantID); err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			log.Printf("sync webhook bench: query merchant %d failed: %v", merchantID, err)
		}
		return
	}

	targetURL := strings.TrimSpace(m.WebhookURL)
	if targetURL == "" {
		return
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(payload))
	if err != nil {
		log.Printf("sync webhook bench: build request for merchant %d failed: %v", merchantID, err)
		return
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("X-GoTrade-Event-ID", eventID)
	httpReq.Header.Set("X-GoTrade-Signature", SignPayload(m.WebhookSecret, payload))

	client := s.httpClient
	if client == nil {
		client = newWebhookHTTPClient(s.cfg.WebhookHTTPTimeout)
	}

	resp, err := client.Do(httpReq)
	if err != nil {
		log.Printf("sync webhook bench: post to %s (event=%s) failed: %v", targetURL, eventID, err)
		return
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		log.Printf("sync webhook bench: post to %s (event=%s) returned HTTP %d", targetURL, eventID, resp.StatusCode)
	}
}

func (s *Service) paymentTopic() string {
	if t := strings.TrimSpace(s.cfg.KafkaPaymentTopic); t != "" {
		return t
	}
	return defaultKafkaPaymentTopic
}

func createOrLoadLatePaymentRefundTx(
	ctx context.Context,
	tx *sqlx.Tx,
	orderID, paymentRecordID uint64,
	amountFen int64,
	nowUTC time.Time,
) (*model.RefundRecord, error) {
	refundNo, err := generatePrefixedNo("REF", nowUTC)
	if err != nil {
		return nil, fmt.Errorf("generate refund number: %w", err)
	}

	const insertRefundQ = `
		INSERT INTO refund_record (
			order_id, payment_record_id, refund_no, amount_fen, reason, status, finished_at
		) VALUES (?, ?, ?, ?, ?, ?, ?)`
	res, err := tx.ExecContext(
		ctx,
		insertRefundQ,
		orderID,
		paymentRecordID,
		refundNo,
		amountFen,
		model.RefundReasonLatePayment,
		model.RefundStatusSucceeded,
		nowUTC,
	)
	if err != nil {
		if isDuplicateKeyErr(err) {
			existing, loadErr := loadRefundByPaymentIDTx(ctx, tx, paymentRecordID)
			if loadErr != nil {
				return nil, loadErr
			}
			if existing != nil {
				return existing, nil
			}
		}
		return nil, fmt.Errorf("insert late payment refund_record: %w", err)
	}

	lastID, err := res.LastInsertId()
	if err != nil {
		return nil, fmt.Errorf("read inserted refund id: %w", err)
	}

	var rr model.RefundRecord
	const selectRefundQ = `SELECT ` + refundRecordColumns + ` FROM refund_record WHERE id = ?`
	if err := tx.GetContext(ctx, &rr, selectRefundQ, lastID); err != nil {
		return nil, fmt.Errorf("load created refund_record: %w", err)
	}
	return &rr, nil
}

func loadRefundByPaymentIDTx(ctx context.Context, tx *sqlx.Tx, paymentRecordID uint64) (*model.RefundRecord, error) {
	var rr model.RefundRecord
	const q = `SELECT ` + refundRecordColumns + ` FROM refund_record WHERE payment_record_id = ?`
	if err := tx.GetContext(ctx, &rr, q, paymentRecordID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("load refund_record by payment_record_id: %w", err)
	}
	return &rr, nil
}

func normalizeCallbackRequest(req CallbackRequest) (CallbackRequest, error) {
	req.PaymentNo = strings.TrimSpace(req.PaymentNo)
	req.GatewayTradeNo = strings.TrimSpace(req.GatewayTradeNo)
	req.Status = strings.ToUpper(strings.TrimSpace(req.Status))

	if req.PaymentNo == "" {
		return req, fmt.Errorf("%w: paymentNo is required", model.ErrBadRequest)
	}
	if len(req.GatewayTradeNo) > maxGatewayTradeNoLen {
		return req, fmt.Errorf("%w: gatewayTradeNo must be at most %d characters", model.ErrBadRequest, maxGatewayTradeNoLen)
	}
	if req.AmountFen <= 0 {
		return req, fmt.Errorf("%w: amountFen must be positive", model.ErrBadRequest)
	}
	if req.Status != model.PaymentStatusSucceeded && req.Status != model.PaymentStatusFailed {
		return req, fmt.Errorf("%w: status must be SUCCEEDED or FAILED", model.ErrBadRequest)
	}
	if req.Status == model.PaymentStatusSucceeded && req.GatewayTradeNo == "" {
		return req, fmt.Errorf("%w: gatewayTradeNo is required when status is SUCCEEDED", model.ErrBadRequest)
	}
	return req, nil
}

func generatePrefixedNo(prefix string, nowUTC time.Time) (string, error) {
	buf := make([]byte, 8)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return prefix + nowUTC.UTC().Format("20060102150405") + hex.EncodeToString(buf), nil
}

func isDuplicateKeyErr(err error) bool {
	var mysqlErr *mysql.MySQLError
	return errors.As(err, &mysqlErr) && mysqlErr.Number == 1062
}

func isDeadlockErr(err error) bool {
	var mysqlErr *mysql.MySQLError
	return errors.As(err, &mysqlErr) && mysqlErr.Number == 1213
}

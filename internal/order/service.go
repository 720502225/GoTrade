package order

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"

	"gotrade/internal/config"
	"gotrade/internal/model"
)

const (
	maxIdempotencyKeyLen       = 80
	maxCancelReasonLen         = 64
	maxDeadlockRetries         = 3
	defaultOrderExpireDuration = 15 * time.Minute
	defaultListLimit           = 20
	maxListLimit               = 100

	tradeOrderColumns = `id, order_no, user_id, merchant_id, sku_id, sku_title_snapshot,
		unit_price_fen, quantity, total_amount_fen, status, idempotency_key,
		request_hash, expires_at, paid_at, canceled_at, cancel_reason,
		created_at, updated_at`
)

// CreateOrderRequest defines inputs for creating a new trade order.
type CreateOrderRequest struct {
	SKUID                uint64 `json:"skuId"`
	Quantity             int    `json:"quantity"`
	ExpectedUnitPriceFen int64  `json:"expectedUnitPriceFen"`
	IdempotencyKey       string `json:"-"`
}

// CreateOrderResult holds the created or idempotently replayed order.
type CreateOrderResult struct {
	Order    *model.TradeOrder `json:"order"`
	Replayed bool              `json:"replayed"`
}

// Service manages trade order creation, retrieval, cancellation, and timeout expiration.
type Service struct {
	db  *sqlx.DB
	cfg config.Config
}

// NewService constructs a new order Service.
func NewService(db *sqlx.DB, cfg config.Config) *Service {
	return &Service{
		db:  db,
		cfg: cfg,
	}
}

// ComputeRequestHash returns a deterministic SHA-256 hex digest for the order payload.
func ComputeRequestHash(skuID uint64, qty int, expectedPriceFen int64) string {
	canonical := fmt.Sprintf("sku=%d|qty=%d|price=%d", skuID, qty, expectedPriceFen)
	sum := sha256.Sum256([]byte(canonical))
	return hex.EncodeToString(sum[:])
}

// CreateOrder creates a new PENDING_PAYMENT trade order and reserves SKU inventory
// atomically within a single MySQL transaction, enforcing idempotency per (user_id, idempotency_key).
func (s *Service) CreateOrder(ctx context.Context, userID uint64, req CreateOrderRequest) (*CreateOrderResult, error) {
	if userID == 0 {
		return nil, fmt.Errorf("%w: invalid user id", model.ErrUnauthorized)
	}

	idemKey, err := validateCreateOrderRequest(req)
	if err != nil {
		return nil, err
	}

	reqHash := ComputeRequestHash(req.SKUID, req.Quantity, req.ExpectedUnitPriceFen)

	// Pre-check idempotency outside the transaction to fast-path replays without opening a TX.
	existing, err := s.getOrderByIdempotencyKey(ctx, userID, idemKey)
	if err == nil {
		if existing.RequestHash == reqHash {
			return &CreateOrderResult{Order: existing, Replayed: true}, nil
		}
		return nil, fmt.Errorf("%w: idempotency key already used with different request payload", model.ErrIdempotencyClash)
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("pre-check order idempotency: %w", err)
	}

	var lastErr error
	for attempt := 0; attempt < maxDeadlockRetries; attempt++ {
		res, err := s.createOrderTx(ctx, userID, req, idemKey, reqHash)
		if err == nil {
			return res, nil
		}
		if !isDeadlockErr(err) || ctx.Err() != nil {
			return nil, err
		}
		lastErr = err
	}
	return nil, lastErr
}

func (s *Service) createOrderTx(ctx context.Context, userID uint64, req CreateOrderRequest, idemKey, reqHash string) (*CreateOrderResult, error) {
	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin create order tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	// Always read authoritative SKU data directly from MySQL inside the transaction.
	var sku model.ProductSKU
	const selectSKUQ = `
		SELECT id, merchant_id, title, price_fen, status, sale_mode, sale_start_at, sale_end_at, version, created_at, updated_at
		FROM product_sku
		WHERE id = ?`
	if err := tx.GetContext(ctx, &sku, selectSKUQ, req.SKUID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: sku not found", model.ErrNotFound)
		}
		return nil, fmt.Errorf("query authoritative sku: %w", err)
	}

	nowUTC := time.Now().UTC()
	if err := validateSKUSaleWindow(&sku, nowUTC); err != nil {
		return nil, err
	}
	if sku.PriceFen != req.ExpectedUnitPriceFen {
		return nil, fmt.Errorf("%w: expected unit price %d, actual %d", model.ErrPriceChanged, req.ExpectedUnitPriceFen, sku.PriceFen)
	}

	orderNo, err := generateOrderNo(nowUTC)
	if err != nil {
		return nil, fmt.Errorf("generate order number: %w", err)
	}

	totalAmountFen := sku.PriceFen * int64(req.Quantity)
	expireDur := s.cfg.OrderExpireDuration
	if expireDur <= 0 {
		expireDur = defaultOrderExpireDuration
	}
	expiresAt := nowUTC.Add(expireDur)

	// Step A: Insert trade_order FIRST so concurrent duplicates on (user_id, idempotency_key)
	// fail on uk_user_idempotency (MySQL 1062) without touching the hot sku_inventory row lock.
	const insertOrderQ = `
		INSERT INTO trade_order (
			order_no, user_id, merchant_id, sku_id, sku_title_snapshot,
			unit_price_fen, quantity, total_amount_fen, status,
			idempotency_key, request_hash, expires_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	res, err := tx.ExecContext(
		ctx,
		insertOrderQ,
		orderNo,
		userID,
		sku.MerchantID,
		sku.ID,
		sku.Title,
		sku.PriceFen,
		req.Quantity,
		totalAmountFen,
		model.OrderStatusPendingPayment,
		idemKey,
		reqHash,
		expiresAt,
	)
	if err != nil {
		if isDuplicateKeyErr(err) {
			_ = tx.Rollback()
			replayed, lookupErr := s.getOrderByIdempotencyKey(ctx, userID, idemKey)
			if lookupErr == nil {
				if replayed.RequestHash == reqHash {
					return &CreateOrderResult{Order: replayed, Replayed: true}, nil
				}
				return nil, fmt.Errorf("%w: idempotency key already used with different request payload", model.ErrIdempotencyClash)
			}
			if !errors.Is(lookupErr, sql.ErrNoRows) {
				return nil, fmt.Errorf("lookup order after duplicate key: %w", lookupErr)
			}
		}
		return nil, fmt.Errorf("insert trade_order: %w", err)
	}

	lastID, err := res.LastInsertId()
	if err != nil {
		return nil, fmt.Errorf("read inserted order id: %w", err)
	}
	orderID := uint64(lastID)

	var created model.TradeOrder
	const selectCreatedQ = `SELECT ` + tradeOrderColumns + ` FROM trade_order WHERE id = ?`
	if err := tx.GetContext(ctx, &created, selectCreatedQ, orderID); err != nil {
		return nil, fmt.Errorf("load created order: %w", err)
	}

	// Step B: Hot-row atomic inventory reserve LAST in the TX to minimize InnoDB row-lock hold duration.
	const reserveStockQ = `
		UPDATE sku_inventory
		SET available = available - ?, reserved = reserved + ?
		WHERE sku_id = ? AND available >= ?`
	invRes, err := tx.ExecContext(ctx, reserveStockQ, req.Quantity, req.Quantity, req.SKUID, req.Quantity)
	if err != nil {
		return nil, fmt.Errorf("reserve sku inventory: %w", err)
	}
	invRows, err := invRes.RowsAffected()
	if err != nil {
		return nil, fmt.Errorf("check reserved inventory rows: %w", err)
	}
	if invRows != 1 {
		return nil, fmt.Errorf("%w: insufficient available stock for sku %d", model.ErrInsufficientStock, req.SKUID)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit create order tx: %w", err)
	}

	return &CreateOrderResult{
		Order:    &created,
		Replayed: false,
	}, nil
}

// GetOrder returns a single ownership-scoped trade order for userID.
func (s *Service) GetOrder(ctx context.Context, userID, orderID uint64) (*model.TradeOrder, error) {
	if userID == 0 {
		return nil, fmt.Errorf("%w: invalid user id", model.ErrUnauthorized)
	}
	if orderID == 0 {
		return nil, fmt.Errorf("%w: order not found", model.ErrNotFound)
	}

	var ord model.TradeOrder
	const q = `SELECT ` + tradeOrderColumns + ` FROM trade_order WHERE id = ? AND user_id = ?`
	if err := s.db.GetContext(ctx, &ord, q, orderID, userID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: order not found", model.ErrNotFound)
		}
		return nil, fmt.Errorf("query trade_order: %w", err)
	}
	return &ord, nil
}

// ListOrders returns paginated trade orders owned by userID ordered newest first.
func (s *Service) ListOrders(ctx context.Context, userID uint64, limit, offset int) ([]model.TradeOrder, error) {
	if userID == 0 {
		return nil, fmt.Errorf("%w: invalid user id", model.ErrUnauthorized)
	}
	if limit <= 0 {
		limit = defaultListLimit
	}
	if limit > maxListLimit {
		limit = maxListLimit
	}
	if offset < 0 {
		offset = 0
	}

	orders := make([]model.TradeOrder, 0)
	const q = `
		SELECT ` + tradeOrderColumns + `
		FROM trade_order
		WHERE user_id = ?
		ORDER BY created_at DESC, id DESC
		LIMIT ? OFFSET ?`
	if err := s.db.SelectContext(ctx, &orders, q, userID, limit, offset); err != nil {
		return nil, fmt.Errorf("list trade_order: %w", err)
	}
	return orders, nil
}

// CancelOrder cancels an ownership-scoped order if it is PENDING_PAYMENT, closing any open
// payment records and releasing reserved SKU inventory atomically. Canceling an already
// CANCELED order returns it idempotently without releasing inventory twice.
func (s *Service) CancelOrder(ctx context.Context, userID, orderID uint64, reason string) (*model.TradeOrder, error) {
	if userID == 0 {
		return nil, fmt.Errorf("%w: invalid user id", model.ErrUnauthorized)
	}
	if orderID == 0 {
		return nil, fmt.Errorf("%w: order not found", model.ErrNotFound)
	}

	reason = strings.TrimSpace(reason)
	if reason == "" {
		reason = model.CancelReasonUser
	}
	if utf8.RuneCountInString(reason) > maxCancelReasonLen {
		return nil, fmt.Errorf("%w: cancel reason must be at most %d characters", model.ErrBadRequest, maxCancelReasonLen)
	}

	var lastErr error
	for attempt := 0; attempt < maxDeadlockRetries; attempt++ {
		ord, err := s.cancelOrderTx(ctx, userID, orderID, reason)
		if err == nil {
			if ord != nil {
				return ord, nil
			}
			return s.GetOrder(ctx, userID, orderID)
		}
		if !isDeadlockErr(err) || ctx.Err() != nil {
			return nil, err
		}
		lastErr = err
	}
	return nil, lastErr
}

func (s *Service) cancelOrderTx(ctx context.Context, userID, orderID uint64, reason string) (*model.TradeOrder, error) {
	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin cancel order tx: %w", err)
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
		return nil, fmt.Errorf("lock order for cancel: %w", err)
	}

	switch ord.Status {
	case model.OrderStatusCanceled:
		// Idempotent return: never release inventory twice.
		return &ord, nil
	case model.OrderStatusPaid:
		return nil, fmt.Errorf("%w: cannot cancel paid order", model.ErrInvalidState)
	case model.OrderStatusPendingPayment:
		// Proceed with atomic cancellation below.
	default:
		return nil, fmt.Errorf("%w: cannot cancel order in status %s", model.ErrInvalidState, ord.Status)
	}

	canceled, err := cancelLockedPendingOrderTx(ctx, tx, &ord, time.Now().UTC(), reason)
	if err != nil {
		return nil, err
	}
	if !canceled {
		return nil, fmt.Errorf("%w: order state changed concurrently", model.ErrInvalidState)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit cancel order tx: %w", err)
	}

	return nil, nil
}

// CancelExpiredOrderByID atomically cancels an expired PENDING_PAYMENT order by ID with
// reason TIMEOUT, reusing the exact payment-verification, open-payment closing, and
// reserved-inventory release logic used by CancelOrder.
func (s *Service) CancelExpiredOrderByID(ctx context.Context, orderID uint64, nowUTC time.Time) (bool, error) {
	if orderID == 0 {
		return false, nil
	}
	if nowUTC.IsZero() {
		nowUTC = time.Now().UTC()
	} else {
		nowUTC = nowUTC.UTC()
	}

	var lastErr error
	for attempt := 0; attempt < maxDeadlockRetries; attempt++ {
		canceled, err := s.cancelExpiredOrderByIDTx(ctx, orderID, nowUTC)
		if err == nil {
			return canceled, nil
		}
		if !isDeadlockErr(err) || ctx.Err() != nil {
			return false, err
		}
		lastErr = err
	}
	return false, lastErr
}

func (s *Service) cancelExpiredOrderByIDTx(ctx context.Context, orderID uint64, nowUTC time.Time) (bool, error) {
	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("begin expire order tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	var ord model.TradeOrder
	const lockOrderQ = `SELECT ` + tradeOrderColumns + ` FROM trade_order WHERE id = ? FOR UPDATE`
	if err := tx.GetContext(ctx, &ord, lockOrderQ, orderID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, nil
		}
		return false, fmt.Errorf("lock order for timeout cancel: %w", err)
	}

	if ord.Status != model.OrderStatusPendingPayment || ord.ExpiresAt.UTC().After(nowUTC) {
		return false, nil
	}

	canceled, err := cancelLockedPendingOrderTx(ctx, tx, &ord, nowUTC, model.CancelReasonTimeout)
	if err != nil {
		if errors.Is(err, model.ErrInvalidState) {
			return false, nil
		}
		return false, err
	}
	if !canceled {
		return false, nil
	}

	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("commit expire order tx: %w", err)
	}

	return true, nil
}

// cancelLockedPendingOrderTx executes the shared atomic cancellation sequence on an order
// row already locked with FOR UPDATE in tx:
//  1. Verify no payment_record with status='SUCCEEDED' exists.
//  2. Conditionally transition trade_order from PENDING_PAYMENT to CANCELED.
//  3. Close open INIT/PAYING payment records.
//  4. Release reserved stock back to available LAST to minimize sku_inventory row-lock duration.
func cancelLockedPendingOrderTx(ctx context.Context, tx *sqlx.Tx, ord *model.TradeOrder, canceledAt time.Time, reason string) (bool, error) {
	var succeededCount int
	const checkPaymentQ = `SELECT COUNT(1) FROM payment_record WHERE order_id = ? AND status = ?`
	if err := tx.GetContext(ctx, &succeededCount, checkPaymentQ, ord.ID, model.PaymentStatusSucceeded); err != nil {
		return false, fmt.Errorf("check succeeded payments for order %d: %w", ord.ID, err)
	}
	if succeededCount > 0 {
		return false, fmt.Errorf("%w: order already has a succeeded payment", model.ErrInvalidState)
	}

	const cancelOrderQ = `
		UPDATE trade_order
		SET status = ?, canceled_at = ?, cancel_reason = ?
		WHERE id = ? AND status = ?`
	res, err := tx.ExecContext(
		ctx,
		cancelOrderQ,
		model.OrderStatusCanceled,
		canceledAt.UTC(),
		reason,
		ord.ID,
		model.OrderStatusPendingPayment,
	)
	if err != nil {
		return false, fmt.Errorf("update trade_order to canceled: %w", err)
	}

	rowsAffected, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("check canceled order rows: %w", err)
	}
	if rowsAffected != 1 {
		return false, nil
	}

	const closePaymentsQ = `
		UPDATE payment_record
		SET status = ?
		WHERE order_id = ? AND status IN (?, ?)`
	if _, err := tx.ExecContext(
		ctx,
		closePaymentsQ,
		model.PaymentStatusClosed,
		ord.ID,
		model.PaymentStatusInit,
		model.PaymentStatusPaying,
	); err != nil {
		return false, fmt.Errorf("close open payment records: %w", err)
	}

	const releaseStockQ = `
		UPDATE sku_inventory
		SET reserved = reserved - ?, available = available + ?
		WHERE sku_id = ? AND reserved >= ?`
	invRes, err := tx.ExecContext(ctx, releaseStockQ, ord.Quantity, ord.Quantity, ord.SKUID, ord.Quantity)
	if err != nil {
		return false, fmt.Errorf("release reserved inventory: %w", err)
	}
	invRows, err := invRes.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("check released inventory rows: %w", err)
	}
	if invRows != 1 {
		return false, fmt.Errorf("release reserved inventory for sku %d order %d: affected %d rows, expected 1", ord.SKUID, ord.ID, invRows)
	}

	return true, nil
}

func (s *Service) getOrderByIdempotencyKey(ctx context.Context, userID uint64, idemKey string) (*model.TradeOrder, error) {
	var ord model.TradeOrder
	const q = `SELECT ` + tradeOrderColumns + ` FROM trade_order WHERE user_id = ? AND idempotency_key = ?`
	if err := s.db.GetContext(ctx, &ord, q, userID, idemKey); err != nil {
		return nil, err
	}
	return &ord, nil
}

func validateCreateOrderRequest(req CreateOrderRequest) (string, error) {
	if req.SKUID == 0 {
		return "", fmt.Errorf("%w: skuId must be positive", model.ErrBadRequest)
	}
	if req.Quantity <= 0 {
		return "", fmt.Errorf("%w: quantity must be positive", model.ErrBadRequest)
	}
	if req.ExpectedUnitPriceFen <= 0 {
		return "", fmt.Errorf("%w: expectedUnitPriceFen must be positive", model.ErrBadRequest)
	}
	if req.ExpectedUnitPriceFen > math.MaxInt64/int64(req.Quantity) {
		return "", fmt.Errorf("%w: total order amount exceeds maximum allowed value", model.ErrBadRequest)
	}

	idemKey := strings.TrimSpace(req.IdempotencyKey)
	if idemKey == "" {
		return "", fmt.Errorf("%w: Idempotency-Key header is required", model.ErrBadRequest)
	}
	if len(idemKey) > maxIdempotencyKeyLen {
		return "", fmt.Errorf("%w: Idempotency-Key must be at most %d characters", model.ErrBadRequest, maxIdempotencyKeyLen)
	}

	return idemKey, nil
}

func validateSKUSaleWindow(sku *model.ProductSKU, nowUTC time.Time) error {
	if sku == nil || sku.Status != model.SKUStatusOnSale {
		return fmt.Errorf("%w: sku is not on sale", model.ErrSaleNotActive)
	}
	if sku.SaleMode == model.SaleModeFlash {
		if sku.SaleStartAt == nil || sku.SaleEndAt == nil {
			return fmt.Errorf("%w: flash sale window is not configured", model.ErrSaleNotActive)
		}
		now := nowUTC.UTC()
		if now.Before(sku.SaleStartAt.UTC()) || now.After(sku.SaleEndAt.UTC()) {
			return fmt.Errorf("%w: outside flash sale window", model.ErrSaleNotActive)
		}
	}
	return nil
}

func generateOrderNo(nowUTC time.Time) (string, error) {
	buf := make([]byte, 8)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return "GT" + nowUTC.UTC().Format("20060102150405") + hex.EncodeToString(buf), nil
}

func isDuplicateKeyErr(err error) bool {
	var mysqlErr *mysql.MySQLError
	return errors.As(err, &mysqlErr) && mysqlErr.Number == 1062
}

func isDeadlockErr(err error) bool {
	var mysqlErr *mysql.MySQLError
	return errors.As(err, &mysqlErr) && mysqlErr.Number == 1213
}

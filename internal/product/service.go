package product

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jmoiron/sqlx"

	"gotrade/internal/merchant"
	"gotrade/internal/model"
)

// CacheInvalidator evicts cached static SKU metadata after writes.
type CacheInvalidator interface {
	InvalidateSKU(ctx context.Context, skuID uint64) error
}

// SKUReader fetches static SKU metadata, typically via a cache-aside layer.
type SKUReader interface {
	GetSKU(ctx context.Context, skuID uint64) (*model.ProductSKU, bool, error)
}

// CreateSKURequest defines inputs for creating a new product SKU and initial inventory.
type CreateSKURequest struct {
	Title        string     `json:"title" binding:"required"`
	PriceFen     int64      `json:"priceFen" binding:"required"`
	Status       string     `json:"status"`
	SaleMode     string     `json:"saleMode"`
	SaleStartAt  *time.Time `json:"saleStartAt"`
	SaleEndAt    *time.Time `json:"saleEndAt"`
	InitialStock int        `json:"initialStock"`
}

// UpdateSKURequest defines partial update inputs for modifying a product SKU.
type UpdateSKURequest struct {
	Title       *string    `json:"title"`
	PriceFen    *int64     `json:"priceFen"`
	Status      *string    `json:"status"`
	SaleMode    *string    `json:"saleMode"`
	SaleStartAt *time.Time `json:"saleStartAt"`
	SaleEndAt   *time.Time `json:"saleEndAt"`
}

// Service manages product SKUs and SKU inventory operations.
type Service struct {
	db          *sqlx.DB
	merchantSvc *merchant.Service
	reader      SKUReader
	invalidator CacheInvalidator
}

// NewService constructs a new product Service.
func NewService(db *sqlx.DB, merchantSvc *merchant.Service, reader SKUReader, invalidator CacheInvalidator) *Service {
	return &Service{
		db:          db,
		merchantSvc: merchantSvc,
		reader:      reader,
		invalidator: invalidator,
	}
}

// CreateSKU inserts a product_sku and its initial sku_inventory row in a single transaction.
func (s *Service) CreateSKU(ctx context.Context, ownerUserID uint64, req CreateSKURequest) (*model.SKUDetail, error) {
	m, err := s.merchantSvc.GetByOwnerUserID(ctx, ownerUserID)
	if err != nil {
		return nil, err
	}

	title := strings.TrimSpace(req.Title)
	if titleLen := utf8.RuneCountInString(title); titleLen == 0 || titleLen > 200 {
		return nil, fmt.Errorf("%w: title must be between 1 and 200 characters", model.ErrBadRequest)
	}
	if req.PriceFen <= 0 {
		return nil, fmt.Errorf("%w: priceFen must be positive", model.ErrBadRequest)
	}
	if req.InitialStock < 0 {
		return nil, fmt.Errorf("%w: initialStock cannot be negative", model.ErrBadRequest)
	}

	status := strings.TrimSpace(req.Status)
	if status == "" {
		status = model.SKUStatusDraft
	}
	if !isValidSKUStatus(status) {
		return nil, fmt.Errorf("%w: invalid sku status %q", model.ErrBadRequest, status)
	}

	saleMode := strings.TrimSpace(req.SaleMode)
	if saleMode == "" {
		saleMode = model.SaleModeNormal
	}
	if !isValidSaleMode(saleMode) {
		return nil, fmt.Errorf("%w: invalid sale mode %q", model.ErrBadRequest, saleMode)
	}

	saleStartAt := toUTC(req.SaleStartAt)
	saleEndAt := toUTC(req.SaleEndAt)
	if err := validateSaleWindow(saleMode, saleStartAt, saleEndAt); err != nil {
		return nil, err
	}

	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin create sku tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	const insertSKUQ = `
		INSERT INTO product_sku (merchant_id, title, price_fen, status, sale_mode, sale_start_at, sale_end_at, version)
		VALUES (?, ?, ?, ?, ?, ?, ?, 0)`
	res, err := tx.ExecContext(ctx, insertSKUQ, m.ID, title, req.PriceFen, status, saleMode, saleStartAt, saleEndAt)
	if err != nil {
		return nil, fmt.Errorf("insert product_sku: %w", err)
	}

	lastID, err := res.LastInsertId()
	if err != nil {
		return nil, fmt.Errorf("read inserted sku id: %w", err)
	}
	skuID := uint64(lastID)

	const insertInvQ = `
		INSERT INTO sku_inventory (sku_id, total_stock, available, reserved, sold)
		VALUES (?, ?, ?, 0, 0)`
	if _, err := tx.ExecContext(ctx, insertInvQ, skuID, req.InitialStock, req.InitialStock); err != nil {
		return nil, fmt.Errorf("insert sku_inventory: %w", err)
	}

	var sku model.ProductSKU
	const selectSKUQ = `
		SELECT id, merchant_id, title, price_fen, status, sale_mode, sale_start_at, sale_end_at, version, created_at, updated_at
		FROM product_sku
		WHERE id = ?`
	if err := tx.GetContext(ctx, &sku, selectSKUQ, skuID); err != nil {
		return nil, fmt.Errorf("load created sku: %w", err)
	}

	var inv model.SKUInventory
	const selectInvQ = `
		SELECT sku_id, total_stock, available, reserved, sold, updated_at
		FROM sku_inventory
		WHERE sku_id = ?`
	if err := tx.GetContext(ctx, &inv, selectInvQ, skuID); err != nil {
		return nil, fmt.Errorf("load created inventory: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit create sku tx: %w", err)
	}

	return &model.SKUDetail{
		SKU:       sku,
		Inventory: inv,
		CacheHit:  false,
	}, nil
}

// UpdateSKU verifies merchant ownership, updates allowed fields and bumps version in MySQL,
// then best-effort invalidates the SKU cache.
func (s *Service) UpdateSKU(ctx context.Context, ownerUserID, skuID uint64, req UpdateSKURequest) (*model.ProductSKU, error) {
	if req.Title == nil && req.PriceFen == nil && req.Status == nil && req.SaleMode == nil && req.SaleStartAt == nil && req.SaleEndAt == nil {
		return nil, fmt.Errorf("%w: at least one field must be provided", model.ErrBadRequest)
	}

	m, err := s.merchantSvc.GetByOwnerUserID(ctx, ownerUserID)
	if err != nil {
		return nil, err
	}

	existing, err := s.GetSKUFromDB(ctx, skuID)
	if err != nil {
		return nil, err
	}
	if existing.MerchantID != m.ID {
		return nil, fmt.Errorf("%w: sku does not belong to merchant", model.ErrForbidden)
	}

	title := existing.Title
	if req.Title != nil {
		t := strings.TrimSpace(*req.Title)
		if titleLen := utf8.RuneCountInString(t); titleLen == 0 || titleLen > 200 {
			return nil, fmt.Errorf("%w: title must be between 1 and 200 characters", model.ErrBadRequest)
		}
		title = t
	}

	priceFen := existing.PriceFen
	if req.PriceFen != nil {
		if *req.PriceFen <= 0 {
			return nil, fmt.Errorf("%w: priceFen must be positive", model.ErrBadRequest)
		}
		priceFen = *req.PriceFen
	}

	status := existing.Status
	if req.Status != nil {
		st := strings.TrimSpace(*req.Status)
		if !isValidSKUStatus(st) {
			return nil, fmt.Errorf("%w: invalid sku status %q", model.ErrBadRequest, st)
		}
		status = st
	}

	saleMode := existing.SaleMode
	if req.SaleMode != nil {
		sm := strings.TrimSpace(*req.SaleMode)
		if !isValidSaleMode(sm) {
			return nil, fmt.Errorf("%w: invalid sale mode %q", model.ErrBadRequest, sm)
		}
		saleMode = sm
	}

	saleStartAt := existing.SaleStartAt
	if req.SaleStartAt != nil {
		saleStartAt = toUTC(req.SaleStartAt)
	}

	saleEndAt := existing.SaleEndAt
	if req.SaleEndAt != nil {
		saleEndAt = toUTC(req.SaleEndAt)
	}

	if err := validateSaleWindow(saleMode, saleStartAt, saleEndAt); err != nil {
		return nil, err
	}

	const updateQ = `
		UPDATE product_sku
		SET title = ?, price_fen = ?, status = ?, sale_mode = ?, sale_start_at = ?, sale_end_at = ?, version = version + 1
		WHERE id = ? AND merchant_id = ?`
	res, err := s.db.ExecContext(ctx, updateQ, title, priceFen, status, saleMode, saleStartAt, saleEndAt, skuID, m.ID)
	if err != nil {
		return nil, fmt.Errorf("update product_sku: %w", err)
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return nil, fmt.Errorf("check updated sku rows: %w", err)
	}
	if rows == 0 {
		return nil, fmt.Errorf("%w: sku not found", model.ErrNotFound)
	}

	updated, err := s.GetSKUFromDB(ctx, skuID)
	if err != nil {
		return nil, err
	}

	if s.invalidator != nil {
		if invErr := s.invalidator.InvalidateSKU(ctx, skuID); invErr != nil {
			log.Printf("WARN: invalidate sku cache failed sku_id=%d err=%v", skuID, invErr)
		}
	}

	return updated, nil
}

// AdjustStock atomically adjusts total_stock and available stock for a merchant-owned SKU.
func (s *Service) AdjustStock(ctx context.Context, ownerUserID, skuID uint64, delta int) (*model.SKUInventory, error) {
	if delta == 0 {
		return nil, fmt.Errorf("%w: delta must be non-zero", model.ErrBadRequest)
	}

	m, err := s.merchantSvc.GetByOwnerUserID(ctx, ownerUserID)
	if err != nil {
		return nil, err
	}

	var skuMerchantID uint64
	const ownerQ = `SELECT merchant_id FROM product_sku WHERE id = ?`
	if err := s.db.GetContext(ctx, &skuMerchantID, ownerQ, skuID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: sku not found", model.ErrNotFound)
		}
		return nil, fmt.Errorf("verify sku ownership: %w", err)
	}
	if skuMerchantID != m.ID {
		return nil, fmt.Errorf("%w: sku does not belong to merchant", model.ErrForbidden)
	}

	const adjustQ = `
		UPDATE sku_inventory
		SET total_stock = total_stock + ?, available = available + ?
		WHERE sku_id = ? AND available + ? >= 0 AND total_stock + ? >= 0`
	res, err := s.db.ExecContext(ctx, adjustQ, delta, delta, skuID, delta, delta)
	if err != nil {
		return nil, fmt.Errorf("adjust sku inventory: %w", err)
	}

	rows, err := res.RowsAffected()
	if err != nil {
		return nil, fmt.Errorf("check adjusted inventory rows: %w", err)
	}
	if rows == 0 {
		return nil, fmt.Errorf("%w: cannot reduce available stock below zero", model.ErrInsufficientStock)
	}

	return s.getInventoryFromDB(ctx, skuID)
}

// ListPublicSKUs returns paginated ON_SALE SKUs ordered by newest first.
func (s *Service) ListPublicSKUs(ctx context.Context, limit, offset int) ([]model.ProductSKU, error) {
	if limit <= 0 {
		limit = 20
	}
	if limit > 100 {
		limit = 100
	}
	if offset < 0 {
		offset = 0
	}

	skus := make([]model.ProductSKU, 0)
	const q = `
		SELECT id, merchant_id, title, price_fen, status, sale_mode, sale_start_at, sale_end_at, version, created_at, updated_at
		FROM product_sku
		WHERE status = ?
		ORDER BY id DESC
		LIMIT ? OFFSET ?`
	if err := s.db.SelectContext(ctx, &skus, q, model.SKUStatusOnSale, limit, offset); err != nil {
		return nil, fmt.Errorf("list public skus: %w", err)
	}
	return skus, nil
}

// GetSKUDetail applies static/dynamic separation: static ProductSKU metadata is read via
// SKUReader (when configured) while live SKUInventory is always read directly from MySQL.
func (s *Service) GetSKUDetail(ctx context.Context, skuID uint64) (*model.SKUDetail, error) {
	var (
		sku      *model.ProductSKU
		cacheHit bool
		err      error
	)

	if s.reader != nil {
		sku, cacheHit, err = s.reader.GetSKU(ctx, skuID)
		if err != nil {
			if errors.Is(err, model.ErrNotFound) {
				return nil, err
			}
			log.Printf("WARN: sku reader failed sku_id=%d, falling back to db: %v", skuID, err)
			sku, err = s.GetSKUFromDB(ctx, skuID)
			if err != nil {
				return nil, err
			}
			cacheHit = false
		}
	} else {
		sku, err = s.GetSKUFromDB(ctx, skuID)
		if err != nil {
			return nil, err
		}
	}

	if sku == nil {
		return nil, fmt.Errorf("%w: sku not found", model.ErrNotFound)
	}

	inv, err := s.getInventoryFromDB(ctx, skuID)
	if err != nil {
		return nil, err
	}

	return &model.SKUDetail{
		SKU:       *sku,
		Inventory: *inv,
		CacheHit:  cacheHit,
	}, nil
}

// GetSKUFromDB loads a ProductSKU directly from MySQL.
func (s *Service) GetSKUFromDB(ctx context.Context, skuID uint64) (*model.ProductSKU, error) {
	var sku model.ProductSKU
	const q = `
		SELECT id, merchant_id, title, price_fen, status, sale_mode, sale_start_at, sale_end_at, version, created_at, updated_at
		FROM product_sku
		WHERE id = ?`
	if err := s.db.GetContext(ctx, &sku, q, skuID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: sku not found", model.ErrNotFound)
		}
		return nil, fmt.Errorf("query product_sku: %w", err)
	}
	return &sku, nil
}

func (s *Service) getInventoryFromDB(ctx context.Context, skuID uint64) (*model.SKUInventory, error) {
	var inv model.SKUInventory
	const q = `
		SELECT sku_id, total_stock, available, reserved, sold, updated_at
		FROM sku_inventory
		WHERE sku_id = ?`
	if err := s.db.GetContext(ctx, &inv, q, skuID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: sku inventory not found", model.ErrNotFound)
		}
		return nil, fmt.Errorf("query sku_inventory: %w", err)
	}
	return &inv, nil
}

func isValidSKUStatus(status string) bool {
	switch status {
	case model.SKUStatusDraft, model.SKUStatusOnSale, model.SKUStatusOffSale:
		return true
	default:
		return false
	}
}

func isValidSaleMode(mode string) bool {
	switch mode {
	case model.SaleModeNormal, model.SaleModeFlash:
		return true
	default:
		return false
	}
}

func toUTC(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}

func validateSaleWindow(saleMode string, startAt, endAt *time.Time) error {
	if startAt != nil && endAt != nil && !endAt.After(*startAt) {
		return fmt.Errorf("%w: saleEndAt must be after saleStartAt", model.ErrBadRequest)
	}
	if saleMode == model.SaleModeFlash && (startAt == nil) != (endAt == nil) {
		return fmt.Errorf("%w: flash sale requires both saleStartAt and saleEndAt", model.ErrBadRequest)
	}
	return nil
}

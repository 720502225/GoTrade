package merchant

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"unicode/utf8"

	"github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"

	"gotrade/internal/auth"
	"gotrade/internal/model"
)

// Service manages merchant onboarding, webhook configuration, and delivery history.
type Service struct {
	db                *sqlx.DB
	authSvc           *auth.Service
	defaultWebhookURL string
}

// NewService constructs a new merchant Service.
func NewService(db *sqlx.DB, authSvc *auth.Service, defaultWebhookURL string) *Service {
	return &Service{
		db:                db,
		authSvc:           authSvc,
		defaultWebhookURL: strings.TrimSpace(defaultWebhookURL),
	}
}

// CreateMerchant creates a merchant profile for ownerUserID and upgrades the user's role
// to MERCHANT atomically in a single MySQL transaction, returning the merchant and a fresh JWT.
func (s *Service) CreateMerchant(ctx context.Context, ownerUserID uint64, name, webhookURL, webhookSecret string) (*model.Merchant, string, error) {
	if ownerUserID == 0 {
		return nil, "", fmt.Errorf("%w: invalid owner user id", model.ErrUnauthorized)
	}

	name = strings.TrimSpace(name)
	if nameLen := utf8.RuneCountInString(name); nameLen == 0 || nameLen > 128 {
		return nil, "", fmt.Errorf("%w: merchant name must be between 1 and 128 characters", model.ErrBadRequest)
	}

	webhookURL = strings.TrimSpace(webhookURL)
	if webhookURL == "" {
		webhookURL = s.defaultWebhookURL
	}
	if webhookURL != "" {
		if err := validateWebhookURL(webhookURL); err != nil {
			return nil, "", err
		}
	}

	webhookSecret = strings.TrimSpace(webhookSecret)
	if webhookSecret == "" {
		secret, err := generateRandomHex(32)
		if err != nil {
			return nil, "", fmt.Errorf("generate webhook secret: %w", err)
		}
		webhookSecret = secret
	} else if len(webhookSecret) > 128 {
		return nil, "", fmt.Errorf("%w: webhookSecret must be at most 128 characters", model.ErrBadRequest)
	}

	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return nil, "", fmt.Errorf("begin create merchant tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	var user model.User
	const userLockQ = `SELECT id, username, password_hash, role, status, created_at, updated_at FROM app_user WHERE id = ? FOR UPDATE`
	if err := tx.GetContext(ctx, &user, userLockQ, ownerUserID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, "", fmt.Errorf("%w: user not found", model.ErrNotFound)
		}
		return nil, "", fmt.Errorf("lock owner user: %w", err)
	}
	if user.Status != "ACTIVE" {
		return nil, "", fmt.Errorf("%w: user account is not active", model.ErrForbidden)
	}

	const insertMerchantQ = `INSERT INTO merchant (owner_user_id, name, webhook_url, webhook_secret, status) VALUES (?, ?, ?, ?, ?)`
	res, err := tx.ExecContext(ctx, insertMerchantQ, ownerUserID, name, webhookURL, webhookSecret, "ACTIVE")
	if err != nil {
		if isDuplicateKeyErr(err) {
			return nil, "", fmt.Errorf("%w: user already owns a merchant", model.ErrConflict)
		}
		return nil, "", fmt.Errorf("insert merchant: %w", err)
	}

	merchantID, err := res.LastInsertId()
	if err != nil {
		return nil, "", fmt.Errorf("read inserted merchant id: %w", err)
	}

	const updateRoleQ = `UPDATE app_user SET role = ? WHERE id = ?`
	if _, err := tx.ExecContext(ctx, updateRoleQ, model.RoleMerchant, ownerUserID); err != nil {
		return nil, "", fmt.Errorf("upgrade user role to merchant: %w", err)
	}

	var m model.Merchant
	const selectMerchantQ = `SELECT id, owner_user_id, name, webhook_url, webhook_secret, status, created_at, updated_at FROM merchant WHERE id = ?`
	if err := tx.GetContext(ctx, &m, selectMerchantQ, merchantID); err != nil {
		return nil, "", fmt.Errorf("load created merchant: %w", err)
	}

	if err := tx.Commit(); err != nil {
		return nil, "", fmt.Errorf("commit create merchant tx: %w", err)
	}

	user.Role = model.RoleMerchant
	var freshToken string
	if s.authSvc != nil {
		freshToken, err = s.authSvc.GenerateToken(&user)
		if err != nil {
			return nil, "", fmt.Errorf("generate merchant token: %w", err)
		}
	}

	return &m, freshToken, nil
}

// UpdateWebhook updates the merchant's webhook URL and/or webhook secret.
func (s *Service) UpdateWebhook(ctx context.Context, ownerUserID uint64, webhookURL, webhookSecret string) (*model.Merchant, error) {
	if ownerUserID == 0 {
		return nil, fmt.Errorf("%w: invalid owner user id", model.ErrUnauthorized)
	}

	webhookURL = strings.TrimSpace(webhookURL)
	webhookSecret = strings.TrimSpace(webhookSecret)
	if webhookURL == "" && webhookSecret == "" {
		return nil, fmt.Errorf("%w: webhookUrl or webhookSecret must be provided", model.ErrBadRequest)
	}

	if webhookURL != "" {
		if err := validateWebhookURL(webhookURL); err != nil {
			return nil, err
		}
	}
	if len(webhookSecret) > 128 {
		return nil, fmt.Errorf("%w: webhookSecret must be at most 128 characters", model.ErrBadRequest)
	}

	existing, err := s.GetByOwnerUserID(ctx, ownerUserID)
	if err != nil {
		return nil, err
	}

	nextURL := existing.WebhookURL
	if webhookURL != "" {
		nextURL = webhookURL
	}
	nextSecret := existing.WebhookSecret
	if webhookSecret != "" {
		nextSecret = webhookSecret
	}

	const updateQ = `UPDATE merchant SET webhook_url = ?, webhook_secret = ? WHERE id = ? AND owner_user_id = ?`
	if _, err := s.db.ExecContext(ctx, updateQ, nextURL, nextSecret, existing.ID, ownerUserID); err != nil {
		return nil, fmt.Errorf("update merchant webhook: %w", err)
	}

	return s.GetByID(ctx, existing.ID)
}

// GetByOwnerUserID retrieves a merchant by its owner's user ID.
func (s *Service) GetByOwnerUserID(ctx context.Context, ownerUserID uint64) (*model.Merchant, error) {
	var m model.Merchant
	const q = `SELECT id, owner_user_id, name, webhook_url, webhook_secret, status, created_at, updated_at FROM merchant WHERE owner_user_id = ?`
	if err := s.db.GetContext(ctx, &m, q, ownerUserID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: merchant not found", model.ErrNotFound)
		}
		return nil, fmt.Errorf("query merchant by owner: %w", err)
	}
	return &m, nil
}

// GetByID retrieves a merchant by its primary key.
func (s *Service) GetByID(ctx context.Context, merchantID uint64) (*model.Merchant, error) {
	var m model.Merchant
	const q = `SELECT id, owner_user_id, name, webhook_url, webhook_secret, status, created_at, updated_at FROM merchant WHERE id = ?`
	if err := s.db.GetContext(ctx, &m, q, merchantID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, fmt.Errorf("%w: merchant not found", model.ErrNotFound)
		}
		return nil, fmt.Errorf("query merchant by id: %w", err)
	}
	return &m, nil
}

// ListWebhookDeliveries returns recent webhook delivery records for the merchant owned by ownerUserID.
func (s *Service) ListWebhookDeliveries(ctx context.Context, ownerUserID uint64, limit int) ([]model.WebhookDelivery, error) {
	m, err := s.GetByOwnerUserID(ctx, ownerUserID)
	if err != nil {
		return nil, err
	}

	if limit <= 0 {
		limit = 50
	}
	if limit > 200 {
		limit = 200
	}

	deliveries := make([]model.WebhookDelivery, 0)
	const q = `
		SELECT id, event_id, merchant_id, order_id, target_url, payload, status, attempts,
		       last_http_status, last_error, delivered_at, created_at, updated_at
		FROM merchant_webhook_delivery
		WHERE merchant_id = ?
		ORDER BY created_at DESC, id DESC
		LIMIT ?`
	if err := s.db.SelectContext(ctx, &deliveries, q, m.ID, limit); err != nil {
		return nil, fmt.Errorf("list webhook deliveries: %w", err)
	}
	return deliveries, nil
}

func validateWebhookURL(raw string) error {
	if len(raw) > 512 {
		return fmt.Errorf("%w: webhookUrl must be at most 512 characters", model.ErrBadRequest)
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("%w: webhookUrl must be a valid http or https URL", model.ErrBadRequest)
	}
	return nil
}

func generateRandomHex(numBytes int) (string, error) {
	b := make([]byte, numBytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func isDuplicateKeyErr(err error) bool {
	var mysqlErr *mysql.MySQLError
	return errors.As(err, &mysqlErr) && mysqlErr.Number == 1062
}

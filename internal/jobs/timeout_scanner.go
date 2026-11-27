package jobs

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/jmoiron/sqlx"

	"gotrade/internal/config"
)

const (
	defaultTimeoutScanInterval = time.Second
	defaultTimeoutBatchSize    = 100
	maxScanPagesPerTick        = 32

	// Uses composite index idx_expiring_orders (status, expires_at, id).
	selectOverdueOrdersSQL = `
SELECT id, expires_at
FROM trade_order
WHERE status = 'PENDING_PAYMENT' AND expires_at <= ?
ORDER BY expires_at ASC, id ASC
LIMIT ?`

	// Keyset pagination continuation using idx_expiring_orders (status, expires_at, id).
	selectOverdueOrdersAfterCursorSQL = `
SELECT id, expires_at
FROM trade_order
WHERE status = 'PENDING_PAYMENT'
  AND expires_at >= ?
  AND expires_at <= ?
  AND (expires_at > ? OR (expires_at = ? AND id > ?))
ORDER BY expires_at ASC, id ASC
LIMIT ?`
)

type overdueOrder struct {
	ID        uint64    `db:"id"`
	ExpiresAt time.Time `db:"expires_at"`
}

type overdueCursor struct {
	expiresAt time.Time
	id        uint64
	valid     bool
}

// ExpiredOrderCanceler cancels a single overdue PENDING_PAYMENT order atomically.
// Satisfied by *order.Service.
type ExpiredOrderCanceler interface {
	CancelExpiredOrderByID(ctx context.Context, orderID uint64, nowUTC time.Time) (bool, error)
}

// TimeoutScanner periodically scans overdue PENDING_PAYMENT orders and cancels each
// order in its own small atomic transaction so one busy row never blocks a batch.
type TimeoutScanner struct {
	db        *sqlx.DB
	canceler  ExpiredOrderCanceler
	interval  time.Duration
	batchSize int

	nowFn             func() time.Time
	listOverdueFn     func(ctx context.Context, nowUTC time.Time, limit int) ([]uint64, error)
	listOverduePageFn func(ctx context.Context, nowUTC time.Time, cursor overdueCursor, limit int) ([]overdueOrder, error)
}

// NewTimeoutScanner constructs a TimeoutScanner from the given database, canceler, and config.
func NewTimeoutScanner(db *sqlx.DB, canceler ExpiredOrderCanceler, cfg config.Config) *TimeoutScanner {
	interval := cfg.TimeoutScanInterval
	if interval <= 0 {
		interval = defaultTimeoutScanInterval
	}
	batchSize := cfg.TimeoutBatchSize
	if batchSize <= 0 {
		batchSize = defaultTimeoutBatchSize
	}

	s := &TimeoutScanner{
		db:        db,
		canceler:  canceler,
		interval:  interval,
		batchSize: batchSize,
		nowFn:     func() time.Time { return time.Now().UTC() },
	}
	s.listOverduePageFn = s.queryOverdueOrders
	return s
}

// ScanOnce finds up to batchSize overdue PENDING_PAYMENT orders and attempts to cancel
// each order individually. It paginates via an (expires_at, id) cursor within the tick
// and skips already-failed orders so a persistently failing order cannot starve newer
// overdue orders behind it. Returns the number of orders transitioned to CANCELED.
func (s *TimeoutScanner) ScanOnce(ctx context.Context) (int, error) {
	if s == nil {
		return 0, errors.New("timeout scanner: scanner is nil")
	}
	if s.canceler == nil {
		return 0, errors.New("timeout scanner: canceler is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	nowFn := s.nowFn
	if nowFn == nil {
		nowFn = time.Now
	}
	nowUTC := nowFn().UTC()

	batchSize := s.batchSize
	if batchSize <= 0 {
		batchSize = defaultTimeoutBatchSize
	}

	useLegacyList := s.listOverdueFn != nil
	pageFn := s.listOverduePageFn
	if pageFn == nil {
		pageFn = s.queryOverdueOrders
	}

	canceledCount := 0
	var errs []error
	failed := make(map[uint64]struct{})
	var cursor overdueCursor

	for page := 0; page < maxScanPagesPerTick; page++ {
		if ctxErr := ctx.Err(); ctxErr != nil {
			errs = append(errs, ctxErr)
			break
		}

		var orders []overdueOrder
		var err error
		if useLegacyList {
			ids, listErr := s.listOverdueFn(ctx, nowUTC, batchSize)
			err = listErr
			if err == nil && len(ids) > 0 {
				orders = make([]overdueOrder, len(ids))
				for i, id := range ids {
					orders[i] = overdueOrder{ID: id, ExpiresAt: nowUTC}
				}
			}
		} else {
			orders, err = pageFn(ctx, nowUTC, cursor, batchSize)
		}
		if err != nil {
			qErr := fmt.Errorf("query overdue orders: %w", err)
			if page == 0 {
				return 0, qErr
			}
			errs = append(errs, qErr)
			break
		}
		if len(orders) == 0 {
			break
		}

		attemptedInPage := 0
		for _, ord := range orders {
			cursor = overdueCursor{
				expiresAt: ord.ExpiresAt.UTC(),
				id:        ord.ID,
				valid:     true,
			}
			if _, skipped := failed[ord.ID]; skipped {
				continue
			}
			if ctxErr := ctx.Err(); ctxErr != nil {
				errs = append(errs, ctxErr)
				return canceledCount, errors.Join(errs...)
			}

			attemptedInPage++
			canceled, cancelErr := s.canceler.CancelExpiredOrderByID(ctx, ord.ID, nowUTC)
			if cancelErr != nil {
				if ctx.Err() != nil {
					errs = append(errs, ctx.Err())
					return canceledCount, errors.Join(errs...)
				}
				log.Printf("WARN: timeout scanner cancel order_id=%d failed: %v", ord.ID, cancelErr)
				errs = append(errs, fmt.Errorf("cancel expired order %d: %w", ord.ID, cancelErr))
				failed[ord.ID] = struct{}{}
				continue
			}
			if canceled {
				canceledCount++
				if canceledCount >= batchSize {
					return canceledCount, errors.Join(errs...)
				}
			}
		}

		if useLegacyList || len(orders) < batchSize || attemptedInPage == 0 {
			break
		}
	}

	return canceledCount, errors.Join(errs...)
}

// Run executes ScanOnce on every tick of the configured scan interval until ctx is canceled.
func (s *TimeoutScanner) Run(ctx context.Context) {
	if s == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}

	interval := s.interval
	if interval <= 0 {
		interval = defaultTimeoutScanInterval
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			canceled, err := s.ScanOnce(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("WARN: timeout scanner cycle completed with errors (canceled=%d): %v", canceled, err)
				continue
			}
			if canceled > 0 {
				log.Printf("INFO: timeout scanner canceled %d expired orders", canceled)
			}
		}
	}
}

func (s *TimeoutScanner) queryOverdueOrders(ctx context.Context, nowUTC time.Time, cursor overdueCursor, limit int) ([]overdueOrder, error) {
	if s.db == nil {
		return nil, errors.New("timeout scanner: mysql db is nil")
	}

	var orders []overdueOrder
	if !cursor.valid {
		if err := s.db.SelectContext(ctx, &orders, selectOverdueOrdersSQL, nowUTC, limit); err != nil {
			return nil, err
		}
		return orders, nil
	}

	cursorExp := cursor.expiresAt.UTC()
	if err := s.db.SelectContext(
		ctx,
		&orders,
		selectOverdueOrdersAfterCursorSQL,
		cursorExp,
		nowUTC,
		cursorExp,
		cursorExp,
		cursor.id,
		limit,
	); err != nil {
		return nil, err
	}
	return orders, nil
}

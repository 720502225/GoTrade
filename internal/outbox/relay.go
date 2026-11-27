package outbox

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/jmoiron/sqlx"

	"gotrade/internal/config"
	"gotrade/internal/model"
)

const (
	defaultPollInterval  = 200 * time.Millisecond
	defaultBatchSize     = 50
	defaultLeaseDuration = 10 * time.Second
	defaultMaxAttempts   = 8

	outboxBackoffBase    = 500 * time.Millisecond
	outboxBackoffCap     = 30 * time.Second
	maxLastErrorRunes    = 500
	detachedWriteTimeout = 5 * time.Second
)

// Publisher publishes serialized outbox events to an external message broker.
type Publisher interface {
	Publish(ctx context.Context, topic, key string, value []byte) error
}

// Relay polls MySQL outbox_event rows using short lease transactions and publishes
// them outside the DB transaction so broker latency never holds InnoDB locks.
type Relay struct {
	db            *sqlx.DB
	pub           Publisher
	pollInterval  time.Duration
	batchSize     int
	leaseDuration time.Duration
	maxAttempts   int
	nowFn         func() time.Time
}

// NewRelay constructs a new outbox Relay with safe defaults for any unset config fields.
func NewRelay(db *sqlx.DB, pub Publisher, cfg config.Config) *Relay {
	pollInterval := cfg.OutboxPollInterval
	if pollInterval <= 0 {
		pollInterval = defaultPollInterval
	}
	batchSize := cfg.OutboxBatchSize
	if batchSize <= 0 {
		batchSize = defaultBatchSize
	}
	leaseDuration := cfg.OutboxLeaseDuration
	if leaseDuration <= 0 {
		leaseDuration = defaultLeaseDuration
	}
	maxAttempts := cfg.OutboxMaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = defaultMaxAttempts
	}

	return &Relay{
		db:            db,
		pub:           pub,
		pollInterval:  pollInterval,
		batchSize:     batchSize,
		leaseDuration: leaseDuration,
		maxAttempts:   maxAttempts,
		nowFn:         func() time.Time { return time.Now().UTC() },
	}
}

type claimedEvent struct {
	event      model.OutboxEvent
	leaseUntil time.Time
}

// Run polls the outbox table on every cfg.OutboxPollInterval tick until ctx is canceled.
func (r *Relay) Run(ctx context.Context) {
	if r == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}

	pollInterval := r.pollInterval
	if pollInterval <= 0 {
		pollInterval = defaultPollInterval
	}

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		if ctx.Err() != nil {
			return
		}
		if _, err := r.DispatchOnce(ctx); err != nil && ctx.Err() == nil {
			log.Printf("outbox relay dispatch error: %v", err)
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// DispatchOnce claims up to cfg.OutboxBatchSize due events in a short transaction,
// commits the lease immediately, publishes each event outside any DB transaction,
// and records SENT / PENDING (with exponential backoff) / DEAD status.
// It returns the number of events successfully marked SENT.
func (r *Relay) DispatchOnce(ctx context.Context) (int, error) {
	if r == nil {
		return 0, errors.New("outbox relay is nil")
	}
	if r.db == nil {
		return 0, errors.New("outbox relay db is nil")
	}
	if r.pub == nil {
		return 0, errors.New("outbox relay publisher is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	claimed, err := r.claimBatch(ctx)
	if err != nil {
		return 0, err
	}
	if len(claimed) == 0 {
		return 0, nil
	}

	maxAttempts := r.maxAttempts
	if maxAttempts <= 0 {
		maxAttempts = defaultMaxAttempts
	}

	sentCount := 0
	var dbErr error

	for i, item := range claimed {
		if ctx.Err() != nil {
			r.releaseClaimedEvents(claimed[i:])
			return sentCount, ctx.Err()
		}

		ev := item.event
		key := strconv.FormatUint(ev.AggregateID, 10)
		pubErr := r.pub.Publish(ctx, ev.Topic, key, []byte(ev.Payload))

		if pubErr == nil {
			updateCtx, cancel := statusUpdateContext(ctx)
			const markSentQ = `
				UPDATE outbox_event
				SET status = ?, locked_until = NULL, last_error = NULL
				WHERE event_id = ? AND status = 'IN_FLIGHT' AND locked_until = ?`
			res, err := r.db.ExecContext(updateCtx, markSentQ, model.OutboxStatusSent, ev.EventID, item.leaseUntil)
			cancel()
			if err != nil {
				dbErr = errors.Join(dbErr, fmt.Errorf("mark outbox event %s sent: %w", ev.EventID, err))
			} else if affected, affErr := res.RowsAffected(); affErr == nil && affected == 0 {
				log.Printf("outbox relay lost lease before marking event %s sent (leaseUntil=%s)",
					ev.EventID, item.leaseUntil.Format(time.RFC3339Nano))
			} else {
				sentCount++
			}
			continue
		}

		if ctx.Err() != nil {
			r.releaseClaimedEvents(claimed[i:])
			return sentCount, ctx.Err()
		}

		attempts := ev.Attempts + 1
		errMsg := TruncateError(pubErr.Error(), maxLastErrorRunes)
		log.Printf("outbox relay publish event %s (topic=%s attempt=%d/%d) failed: %v",
			ev.EventID, ev.Topic, attempts, maxAttempts, pubErr)

		updateCtx, cancel := statusUpdateContext(ctx)
		if attempts >= maxAttempts {
			const markDeadQ = `
				UPDATE outbox_event
				SET status = ?, attempts = ?, locked_until = NULL, last_error = ?
				WHERE event_id = ? AND status = 'IN_FLIGHT' AND locked_until = ?`
			res, err := r.db.ExecContext(
				updateCtx,
				markDeadQ,
				model.OutboxStatusDead,
				attempts,
				errMsg,
				ev.EventID,
				item.leaseUntil,
			)
			if err != nil {
				dbErr = errors.Join(dbErr, fmt.Errorf("mark outbox event %s dead: %w", ev.EventID, err))
			} else if affected, affErr := res.RowsAffected(); affErr == nil && affected == 0 {
				log.Printf("outbox relay lost lease before marking event %s dead (leaseUntil=%s)",
					ev.EventID, item.leaseUntil.Format(time.RFC3339Nano))
			}
		} else {
			nextRetryAt := r.nowUTC().Add(BackoffDuration(attempts)).UTC().Truncate(time.Millisecond)
			const markRetryQ = `
				UPDATE outbox_event
				SET status = ?, attempts = ?, next_retry_at = ?, locked_until = NULL, last_error = ?
				WHERE event_id = ? AND status = 'IN_FLIGHT' AND locked_until = ?`
			res, err := r.db.ExecContext(
				updateCtx,
				markRetryQ,
				model.OutboxStatusPending,
				attempts,
				nextRetryAt,
				errMsg,
				ev.EventID,
				item.leaseUntil,
			)
			if err != nil {
				dbErr = errors.Join(dbErr, fmt.Errorf("schedule outbox event %s retry: %w", ev.EventID, err))
			} else if affected, affErr := res.RowsAffected(); affErr == nil && affected == 0 {
				log.Printf("outbox relay lost lease before rescheduling event %s (leaseUntil=%s)",
					ev.EventID, item.leaseUntil.Format(time.RFC3339Nano))
			}
		}
		cancel()
	}

	return sentCount, dbErr
}

func (r *Relay) releaseClaimedEvents(items []claimedEvent) {
	if len(items) == 0 {
		return
	}
	releaseCtx, cancel := context.WithTimeout(context.Background(), detachedWriteTimeout)
	defer cancel()

	const releaseQ = `
		UPDATE outbox_event
		SET status = ?, locked_until = NULL
		WHERE event_id = ? AND status = 'IN_FLIGHT' AND locked_until = ?`
	for _, item := range items {
		if _, err := r.db.ExecContext(
			releaseCtx,
			releaseQ,
			model.OutboxStatusPending,
			item.event.EventID,
			item.leaseUntil,
		); err != nil {
			log.Printf("outbox relay release event %s back to pending failed: %v", item.event.EventID, err)
		}
	}
}

// claimBatch leases a batch of due PENDING or lease-expired IN_FLIGHT outbox rows
// inside a short transaction using FOR UPDATE SKIP LOCKED and commits immediately.
func (r *Relay) claimBatch(ctx context.Context) ([]claimedEvent, error) {
	nowUTC := r.nowUTC()
	leaseDuration := r.leaseDuration
	if leaseDuration <= 0 {
		leaseDuration = defaultLeaseDuration
	}
	batchSize := r.batchSize
	if batchSize <= 0 {
		batchSize = defaultBatchSize
	}
	maxAttempts := r.maxAttempts
	if maxAttempts <= 0 {
		maxAttempts = defaultMaxAttempts
	}
	lockedUntil := nowUTC.Add(leaseDuration).UTC().Truncate(time.Millisecond)

	tx, err := r.db.BeginTxx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin outbox lease claim tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback()
	}()

	const selectDueQ = `
		SELECT event_id, event_type, aggregate_type, aggregate_id, topic, payload,
		       status, attempts, next_retry_at, locked_until, last_error, created_at, updated_at
		FROM outbox_event
		WHERE (status = 'PENDING' AND next_retry_at <= ?)
		   OR (status = 'IN_FLIGHT' AND locked_until <= ?)
		ORDER BY created_at ASC
		LIMIT ?
		FOR UPDATE SKIP LOCKED`

	events := make([]model.OutboxEvent, 0, batchSize)
	if err := tx.SelectContext(ctx, &events, selectDueQ, nowUTC, nowUTC, batchSize); err != nil {
		return nil, fmt.Errorf("select due outbox events: %w", err)
	}
	if len(events) == 0 {
		return nil, nil
	}

	const leasePendingQ = `
		UPDATE outbox_event
		SET status = ?, locked_until = ?
		WHERE event_id = ?`
	const reclaimInFlightQ = `
		UPDATE outbox_event
		SET status = ?, attempts = ?, locked_until = ?
		WHERE event_id = ?`
	const deadLetterExpiredQ = `
		UPDATE outbox_event
		SET status = ?, attempts = ?, locked_until = NULL, last_error = ?
		WHERE event_id = ?`

	claimed := make([]claimedEvent, 0, len(events))
	for _, ev := range events {
		if ev.Status == model.OutboxStatusInFlight {
			nextAttempts := ev.Attempts + 1
			if nextAttempts >= maxAttempts {
				errMsg := TruncateError("outbox lease expired: max attempts reached", maxLastErrorRunes)
				if _, err := tx.ExecContext(
					ctx,
					deadLetterExpiredQ,
					model.OutboxStatusDead,
					nextAttempts,
					errMsg,
					ev.EventID,
				); err != nil {
					return nil, fmt.Errorf("dead-letter expired outbox event %s: %w", ev.EventID, err)
				}
				log.Printf("outbox relay dead-lettered expired lease event %s (attempts=%d/%d)",
					ev.EventID, nextAttempts, maxAttempts)
				continue
			}

			if _, err := tx.ExecContext(
				ctx,
				reclaimInFlightQ,
				model.OutboxStatusInFlight,
				nextAttempts,
				lockedUntil,
				ev.EventID,
			); err != nil {
				return nil, fmt.Errorf("reclaim expired outbox event %s: %w", ev.EventID, err)
			}
			ev.Attempts = nextAttempts
			ev.Status = model.OutboxStatusInFlight
			lu := lockedUntil
			ev.LockedUntil = &lu
			claimed = append(claimed, claimedEvent{
				event:      ev,
				leaseUntil: lockedUntil,
			})
			continue
		}

		if _, err := tx.ExecContext(ctx, leasePendingQ, model.OutboxStatusInFlight, lockedUntil, ev.EventID); err != nil {
			return nil, fmt.Errorf("lease outbox event %s: %w", ev.EventID, err)
		}
		ev.Status = model.OutboxStatusInFlight
		lu := lockedUntil
		ev.LockedUntil = &lu
		claimed = append(claimed, claimedEvent{
			event:      ev,
			leaseUntil: lockedUntil,
		})
	}

	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit outbox lease claim tx: %w", err)
	}
	return claimed, nil
}

func (r *Relay) nowUTC() time.Time {
	if r != nil && r.nowFn != nil {
		return r.nowFn().UTC().Truncate(time.Millisecond)
	}
	return time.Now().UTC().Truncate(time.Millisecond)
}

// BackoffDuration returns the exponential retry backoff for a 1-indexed failure count:
// 500ms, 1s, 2s, 4s, 8s, 16s, capped at 30s.
func BackoffDuration(attempts int) time.Duration {
	if attempts <= 1 {
		return outboxBackoffBase
	}
	d := outboxBackoffBase
	for i := 1; i < attempts; i++ {
		if d >= outboxBackoffCap/2 {
			return outboxBackoffCap
		}
		d *= 2
	}
	if d > outboxBackoffCap {
		return outboxBackoffCap
	}
	return d
}

// TruncateError truncates s to at most maxRunes valid UTF-8 runes so error strings
// never exceed MySQL VARCHAR(500) column limits.
func TruncateError(s string, maxRunes int) string {
	if maxRunes <= 0 || s == "" {
		return ""
	}
	if utf8.RuneCountInString(s) <= maxRunes {
		return s
	}
	count := 0
	for i := range s {
		if count == maxRunes {
			return s[:i]
		}
		count++
	}
	return s
}

func statusUpdateContext(parent context.Context) (context.Context, context.CancelFunc) {
	if parent != nil && parent.Err() == nil {
		return parent, func() {}
	}
	return context.WithTimeout(context.Background(), detachedWriteTimeout)
}

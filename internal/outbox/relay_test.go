package outbox

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/jmoiron/sqlx"

	"gotrade/internal/config"
	"gotrade/internal/model"
	"gotrade/internal/mq"
)

// Compile-time guarantee that mq.KafkaPublisher satisfies outbox.Publisher.
var _ Publisher = (*mq.KafkaPublisher)(nil)

func TestBackoffDuration(t *testing.T) {
	tests := []struct {
		name     string
		attempts int
		want     time.Duration
	}{
		{name: "negative attempts defaults to base", attempts: -1, want: 500 * time.Millisecond},
		{name: "zero attempts defaults to base", attempts: 0, want: 500 * time.Millisecond},
		{name: "first failure", attempts: 1, want: 500 * time.Millisecond},
		{name: "second failure", attempts: 2, want: 1 * time.Second},
		{name: "third failure", attempts: 3, want: 2 * time.Second},
		{name: "fourth failure", attempts: 4, want: 4 * time.Second},
		{name: "fifth failure", attempts: 5, want: 8 * time.Second},
		{name: "sixth failure", attempts: 6, want: 16 * time.Second},
		{name: "seventh failure hits 30s cap", attempts: 7, want: 30 * time.Second},
		{name: "large failure count stays capped", attempts: 100, want: 30 * time.Second},
		{name: "max int does not overflow", attempts: math.MaxInt, want: 30 * time.Second},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := BackoffDuration(tc.attempts)
			if got != tc.want {
				t.Fatalf("BackoffDuration(%d) = %v, want %v", tc.attempts, got, tc.want)
			}
		})
	}
}

func TestTruncateError(t *testing.T) {
	if got := TruncateError("", 10); got != "" {
		t.Fatalf("expected empty string, got %q", got)
	}
	if got := TruncateError("hello", 0); got != "" {
		t.Fatalf("expected empty string when maxRunes=0, got %q", got)
	}
	if got := TruncateError("hello", 5); got != "hello" {
		t.Fatalf("expected exact fit to remain unchanged, got %q", got)
	}
	if got := TruncateError("abcdef", 4); got != "abcd" {
		t.Fatalf("expected ascii truncation to abcd, got %q", got)
	}

	// Multi-byte UTF-8 runes must never be split mid-character.
	utf8Err := strings.Repeat("错", 510)
	truncated := TruncateError(utf8Err, 500)
	if !utf8.ValidString(truncated) {
		t.Fatalf("truncated string is not valid UTF-8")
	}
	if gotRunes := utf8.RuneCountInString(truncated); gotRunes != 500 {
		t.Fatalf("expected 500 runes, got %d", gotRunes)
	}
}

func TestNewRelayDefaultsAndGuards(t *testing.T) {
	r := NewRelay(nil, nil, config.Config{})
	if r.pollInterval != defaultPollInterval {
		t.Fatalf("pollInterval = %v, want %v", r.pollInterval, defaultPollInterval)
	}
	if r.batchSize != defaultBatchSize {
		t.Fatalf("batchSize = %d, want %d", r.batchSize, defaultBatchSize)
	}
	if r.leaseDuration != defaultLeaseDuration {
		t.Fatalf("leaseDuration = %v, want %v", r.leaseDuration, defaultLeaseDuration)
	}
	if r.maxAttempts != defaultMaxAttempts {
		t.Fatalf("maxAttempts = %d, want %d", r.maxAttempts, defaultMaxAttempts)
	}

	if sent, err := r.DispatchOnce(context.Background()); err == nil || sent != 0 {
		t.Fatalf("expected error with nil db, got sent=%d err=%v", sent, err)
	}

	// Run must exit promptly when passed an already-canceled context.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	done := make(chan struct{})
	go func() {
		r.Run(ctx)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Relay.Run did not exit promptly on canceled context")
	}
}

func TestComputeWebhookHMAC(t *testing.T) {
	secret := "merchant-webhook-secret-123"
	payload := []byte(`{"eventId":"evt-001","orderId":42,"totalAmountFen":19900}`)

	sig := mq.ComputeWebhookHMAC(secret, payload)
	if len(sig) != 64 {
		t.Fatalf("expected 64-char hex HMAC-SHA256 digest, got len=%d (%q)", len(sig), sig)
	}
	if sig != strings.ToLower(sig) {
		t.Fatalf("expected lowercase hex digest, got %q", sig)
	}

	// Verify against independent standard library HMAC-SHA256 computation.
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(payload)
	want := hex.EncodeToString(mac.Sum(nil))
	if sig != want {
		t.Fatalf("ComputeWebhookHMAC = %q, want %q", sig, want)
	}

	// Different secret or payload must produce distinct signatures.
	if other := mq.ComputeWebhookHMAC("other-secret", payload); other == sig {
		t.Fatalf("expected different signature for different secret")
	}
	if other := mq.ComputeWebhookHMAC(secret, []byte(`{"eventId":"evt-002"}`)); other == sig {
		t.Fatalf("expected different signature for different payload")
	}
}

func TestWebhookRetryBackoff(t *testing.T) {
	tests := []struct {
		retry int
		want  time.Duration
	}{
		{retry: 0, want: 100 * time.Millisecond},
		{retry: 1, want: 100 * time.Millisecond},
		{retry: 2, want: 300 * time.Millisecond},
		{retry: 3, want: 700 * time.Millisecond},
		{retry: 4, want: 1500 * time.Millisecond},
		{retry: 5, want: 3100 * time.Millisecond},
		{retry: 9, want: 30 * time.Second},
		{retry: 100, want: 30 * time.Second},
	}

	for _, tc := range tests {
		if got := mq.WebhookRetryBackoff(tc.retry); got != tc.want {
			t.Fatalf("WebhookRetryBackoff(%d) = %v, want %v", tc.retry, got, tc.want)
		}
	}
}

type fakeOutboxDB struct {
	mu     sync.Mutex
	rows   map[string]*model.OutboxEvent
	order  []string
	sqlLog []string
}

func newFakeOutboxDB(events ...model.OutboxEvent) *fakeOutboxDB {
	f := &fakeOutboxDB{rows: make(map[string]*model.OutboxEvent, len(events))}
	for _, ev := range events {
		cp := ev
		f.rows[ev.EventID] = &cp
		f.order = append(f.order, ev.EventID)
	}
	return f
}

func (f *fakeOutboxDB) sqlxDB() *sqlx.DB {
	return sqlx.NewDb(sql.OpenDB(&fakeOutboxConnector{db: f}), "mysql")
}

func (f *fakeOutboxDB) get(id string) model.OutboxEvent {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := *f.rows[id]
	if cp.LockedUntil != nil {
		t := *cp.LockedUntil
		cp.LockedUntil = &t
	}
	if cp.LastError != nil {
		s := *cp.LastError
		cp.LastError = &s
	}
	return cp
}

type fakeOutboxConnector struct{ db *fakeOutboxDB }

func (c *fakeOutboxConnector) Connect(context.Context) (driver.Conn, error) {
	return &fakeOutboxConn{db: c.db}, nil
}
func (c *fakeOutboxConnector) Driver() driver.Driver { return nil }

type fakeOutboxConn struct{ db *fakeOutboxDB }

func (c *fakeOutboxConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unsupported") }
func (c *fakeOutboxConn) Close() error                        { return nil }
func (c *fakeOutboxConn) Begin() (driver.Tx, error)           { return &fakeOutboxTx{}, nil }
func (c *fakeOutboxConn) BeginTx(context.Context, driver.TxOptions) (driver.Tx, error) {
	return &fakeOutboxTx{}, nil
}

type fakeOutboxTx struct{}

func (t *fakeOutboxTx) Commit() error   { return nil }
func (t *fakeOutboxTx) Rollback() error { return nil }

func (c *fakeOutboxConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.db.mu.Lock()
	defer c.db.mu.Unlock()
	c.db.sqlLog = append(c.db.sqlLog, query)

	if !strings.Contains(query, "FROM outbox_event") {
		return nil, fmt.Errorf("unexpected query: %s", query)
	}
	nowPending := args[0].Value.(time.Time)
	nowInFlight := args[1].Value.(time.Time)
	limit := int(args[2].Value.(int64))

	var matched []model.OutboxEvent
	for _, id := range c.db.order {
		ev := c.db.rows[id]
		duePending := ev.Status == model.OutboxStatusPending && !ev.NextRetryAt.After(nowPending)
		dueInFlight := ev.Status == model.OutboxStatusInFlight && ev.LockedUntil != nil && !ev.LockedUntil.After(nowInFlight)
		if duePending || dueInFlight {
			matched = append(matched, *ev)
			if len(matched) >= limit {
				break
			}
		}
	}
	return &fakeOutboxRows{events: matched}, nil
}

func (c *fakeOutboxConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.db.mu.Lock()
	defer c.db.mu.Unlock()
	c.db.sqlLog = append(c.db.sqlLog, query)

	q := strings.Join(strings.Fields(query), " ")

	switch {
	case strings.Contains(q, "SET status = ?, locked_until = NULL, last_error = NULL WHERE event_id = ? AND status = 'IN_FLIGHT' AND locked_until = ?"):
		status := args[0].Value.(string)
		id := args[1].Value.(string)
		fence := args[2].Value.(time.Time)
		ev := c.db.rows[id]
		if ev == nil || ev.Status != model.OutboxStatusInFlight || ev.LockedUntil == nil || !ev.LockedUntil.Equal(fence) {
			return driver.RowsAffected(0), nil
		}
		ev.Status = status
		ev.LockedUntil = nil
		ev.LastError = nil
		return driver.RowsAffected(1), nil

	case strings.Contains(q, "SET status = ?, attempts = ?, locked_until = NULL, last_error = ? WHERE event_id = ? AND status = 'IN_FLIGHT' AND locked_until = ?"):
		status := args[0].Value.(string)
		attempts := int(args[1].Value.(int64))
		lastErr := args[2].Value.(string)
		id := args[3].Value.(string)
		fence := args[4].Value.(time.Time)
		ev := c.db.rows[id]
		if ev == nil || ev.Status != model.OutboxStatusInFlight || ev.LockedUntil == nil || !ev.LockedUntil.Equal(fence) {
			return driver.RowsAffected(0), nil
		}
		ev.Status = status
		ev.Attempts = attempts
		ev.LockedUntil = nil
		ev.LastError = &lastErr
		return driver.RowsAffected(1), nil

	case strings.Contains(q, "SET status = ?, attempts = ?, next_retry_at = ?, locked_until = NULL, last_error = ? WHERE event_id = ? AND status = 'IN_FLIGHT' AND locked_until = ?"):
		status := args[0].Value.(string)
		attempts := int(args[1].Value.(int64))
		nextRetry := args[2].Value.(time.Time)
		lastErr := args[3].Value.(string)
		id := args[4].Value.(string)
		fence := args[5].Value.(time.Time)
		ev := c.db.rows[id]
		if ev == nil || ev.Status != model.OutboxStatusInFlight || ev.LockedUntil == nil || !ev.LockedUntil.Equal(fence) {
			return driver.RowsAffected(0), nil
		}
		ev.Status = status
		ev.Attempts = attempts
		ev.NextRetryAt = nextRetry
		ev.LockedUntil = nil
		ev.LastError = &lastErr
		return driver.RowsAffected(1), nil

	case strings.Contains(q, "SET status = ?, locked_until = NULL WHERE event_id = ? AND status = 'IN_FLIGHT' AND locked_until = ?"):
		status := args[0].Value.(string)
		id := args[1].Value.(string)
		fence := args[2].Value.(time.Time)
		ev := c.db.rows[id]
		if ev == nil || ev.Status != model.OutboxStatusInFlight || ev.LockedUntil == nil || !ev.LockedUntil.Equal(fence) {
			return driver.RowsAffected(0), nil
		}
		ev.Status = status
		ev.LockedUntil = nil
		return driver.RowsAffected(1), nil

	case strings.Contains(q, "SET status = ?, attempts = ?, locked_until = ? WHERE event_id = ?"):
		status := args[0].Value.(string)
		attempts := int(args[1].Value.(int64))
		lu := args[2].Value.(time.Time)
		id := args[3].Value.(string)
		ev := c.db.rows[id]
		ev.Status = status
		ev.Attempts = attempts
		ev.LockedUntil = &lu
		return driver.RowsAffected(1), nil

	case strings.Contains(q, "SET status = ?, attempts = ?, locked_until = NULL, last_error = ? WHERE event_id = ?"):
		status := args[0].Value.(string)
		attempts := int(args[1].Value.(int64))
		lastErr := args[2].Value.(string)
		id := args[3].Value.(string)
		ev := c.db.rows[id]
		ev.Status = status
		ev.Attempts = attempts
		ev.LockedUntil = nil
		ev.LastError = &lastErr
		return driver.RowsAffected(1), nil

	case strings.Contains(q, "SET status = ?, locked_until = ? WHERE event_id = ?"):
		status := args[0].Value.(string)
		lu := args[1].Value.(time.Time)
		id := args[2].Value.(string)
		ev := c.db.rows[id]
		ev.Status = status
		ev.LockedUntil = &lu
		return driver.RowsAffected(1), nil
	}

	return nil, fmt.Errorf("unexpected exec: %s", q)
}

type fakeOutboxRows struct {
	events []model.OutboxEvent
	idx    int
}

func (r *fakeOutboxRows) Columns() []string {
	return []string{
		"event_id", "event_type", "aggregate_type", "aggregate_id", "topic", "payload",
		"status", "attempts", "next_retry_at", "locked_until", "last_error", "created_at", "updated_at",
	}
}
func (r *fakeOutboxRows) Close() error { return nil }
func (r *fakeOutboxRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.events) {
		return io.EOF
	}
	ev := r.events[r.idx]
	r.idx++
	var lu any
	if ev.LockedUntil != nil {
		lu = *ev.LockedUntil
	}
	var le any
	if ev.LastError != nil {
		le = *ev.LastError
	}
	dest[0] = ev.EventID
	dest[1] = ev.EventType
	dest[2] = ev.AggregateType
	dest[3] = int64(ev.AggregateID)
	dest[4] = ev.Topic
	dest[5] = ev.Payload
	dest[6] = ev.Status
	dest[7] = int64(ev.Attempts)
	dest[8] = ev.NextRetryAt
	dest[9] = lu
	dest[10] = le
	dest[11] = ev.CreatedAt
	dest[12] = ev.UpdatedAt
	return nil
}

type funcPublisher struct {
	fn func(ctx context.Context, topic, key string, value []byte) error
}

func (p funcPublisher) Publish(ctx context.Context, topic, key string, value []byte) error {
	return p.fn(ctx, topic, key, value)
}

func TestRelayLeaseFencingPreventsStaleClobber(t *testing.T) {
	t0 := time.Date(2026, 11, 24, 10, 0, 0, 123_456_789, time.UTC)

	for _, tc := range []struct {
		name       string
		staleErr   error
		maxAttempt int
	}{
		{name: "stale markSentQ fenced", staleErr: nil, maxAttempt: 8},
		{name: "stale markRetryQ fenced", staleErr: errors.New("broker timeout"), maxAttempt: 8},
		{name: "stale markDeadQ fenced", staleErr: errors.New("broker down"), maxAttempt: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newFakeOutboxDB(model.OutboxEvent{
				EventID:     "evt-fence",
				AggregateID: 1,
				Topic:       "payments",
				Payload:     `{"ok":true}`,
				Status:      model.OutboxStatusPending,
				NextRetryAt: t0.Add(-time.Second),
				CreatedAt:   t0.Add(-time.Minute),
			})
			db := store.sqlxDB()
			defer db.Close()

			leaseB := t0.Add(21 * time.Second).Truncate(time.Millisecond)
			relayA := NewRelay(db, funcPublisher{fn: func(_ context.Context, _, _ string, _ []byte) error {
				// Simulate Relay A stalling past its lease while Relay B reclaims the row.
				store.mu.Lock()
				ev := store.rows["evt-fence"]
				ev.Status = model.OutboxStatusInFlight
				ev.Attempts = 1
				lu := leaseB
				ev.LockedUntil = &lu
				store.mu.Unlock()
				return tc.staleErr
			}}, config.Config{
				OutboxLeaseDuration: 10 * time.Second,
				OutboxMaxAttempts:   tc.maxAttempt,
			})
			relayA.nowFn = func() time.Time { return t0 }

			sent, err := relayA.DispatchOnce(context.Background())
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if sent != 0 {
				t.Fatalf("stale relayA must not count fenced row as sent, got sent=%d", sent)
			}

			after := store.get("evt-fence")
			if after.Status != model.OutboxStatusInFlight || after.LockedUntil == nil || !after.LockedUntil.Equal(leaseB) || after.Attempts != 1 {
				t.Fatalf("Relay A clobbered Relay B's lease! got=%+v", after)
			}
		})
	}
}

func TestRelayContextInterruptionReleasesUnattemptedWithoutBurningAttempts(t *testing.T) {
	t0 := time.Date(2026, 11, 24, 10, 0, 0, 0, time.UTC)

	for _, tc := range []struct {
		name    string
		makeCtx func() (context.Context, func())
		wantErr error
	}{
		{
			name: "context canceled",
			makeCtx: func() (context.Context, func()) {
				ctx, cancel := context.WithCancel(context.Background())
				return ctx, cancel
			},
			wantErr: context.Canceled,
		},
		{
			name: "context deadline exceeded",
			makeCtx: func() (context.Context, func()) {
				ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(20*time.Millisecond))
				return ctx, func() {
					<-ctx.Done()
					cancel()
				}
			},
			wantErr: context.DeadlineExceeded,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newFakeOutboxDB(
				model.OutboxEvent{EventID: "e1", AggregateID: 1, Topic: "t", Payload: "{}", Status: model.OutboxStatusPending, NextRetryAt: t0.Add(-time.Second), CreatedAt: t0},
				model.OutboxEvent{EventID: "e2", AggregateID: 2, Topic: "t", Payload: "{}", Status: model.OutboxStatusPending, NextRetryAt: t0.Add(-time.Second), CreatedAt: t0.Add(time.Millisecond)},
				model.OutboxEvent{EventID: "e3", AggregateID: 3, Topic: "t", Payload: "{}", Status: model.OutboxStatusPending, NextRetryAt: t0.Add(-time.Second), CreatedAt: t0.Add(2 * time.Millisecond)},
			)
			db := store.sqlxDB()
			defer db.Close()

			ctx, triggerInterrupt := tc.makeCtx()
			var pubCalls []string
			relay := NewRelay(db, funcPublisher{fn: func(pctx context.Context, _, key string, _ []byte) error {
				pubCalls = append(pubCalls, key)
				if key == "2" {
					triggerInterrupt()
					return pctx.Err()
				}
				return nil
			}}, config.Config{OutboxBatchSize: 10, OutboxMaxAttempts: 5})
			relay.nowFn = func() time.Time { return t0 }

			sent, err := relay.DispatchOnce(ctx)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("DispatchOnce err = %v, want %v", err, tc.wantErr)
			}
			if sent != 1 {
				t.Fatalf("sent = %d, want 1", sent)
			}
			if len(pubCalls) != 2 || pubCalls[0] != "1" || pubCalls[1] != "2" {
				t.Fatalf("expected only e1 and e2 attempted, got %v", pubCalls)
			}

			e1, e2, e3 := store.get("e1"), store.get("e2"), store.get("e3")
			if e1.Status != model.OutboxStatusSent || e1.Attempts != 0 {
				t.Fatalf("e1 = %+v, want SENT attempts=0", e1)
			}
			for _, ev := range []model.OutboxEvent{e2, e3} {
				if ev.Status != model.OutboxStatusPending || ev.Attempts != 0 || ev.LockedUntil != nil {
					t.Fatalf("unattempted/interrupted event %s must be released to PENDING without burning attempts, got %+v", ev.EventID, ev)
				}
			}
		})
	}
}

func TestRelayCrashedLeaseReclaimIncrementsAttemptsAndDeadLetters(t *testing.T) {
	t0 := time.Date(2026, 11, 24, 10, 0, 0, 0, time.UTC)
	expired := t0.Add(-time.Minute)

	store := newFakeOutboxDB(
		model.OutboxEvent{
			EventID:     "e-reclaim",
			AggregateID: 10,
			Topic:       "payments",
			Payload:     `{"id":10}`,
			Status:      model.OutboxStatusInFlight,
			Attempts:    1,
			NextRetryAt: expired,
			LockedUntil: &expired,
			CreatedAt:   expired,
		},
		model.OutboxEvent{
			EventID:     "e-exhausted",
			AggregateID: 11,
			Topic:       "payments",
			Payload:     `{"id":11}`,
			Status:      model.OutboxStatusInFlight,
			Attempts:    2, // maxAttempts=3 => reclaim increments to 3 => DEAD immediately
			NextRetryAt: expired,
			LockedUntil: &expired,
			CreatedAt:   expired.Add(time.Millisecond),
		},
	)
	db := store.sqlxDB()
	defer db.Close()

	var published atomic.Int32
	var seenKeys []string
	relay := NewRelay(db, funcPublisher{fn: func(_ context.Context, _, key string, _ []byte) error {
		published.Add(1)
		seenKeys = append(seenKeys, key)
		return nil
	}}, config.Config{
		OutboxBatchSize:     10,
		OutboxLeaseDuration: 10 * time.Second,
		OutboxMaxAttempts:   3,
	})
	relay.nowFn = func() time.Time { return t0 }

	sent, err := relay.DispatchOnce(context.Background())
	if err != nil {
		t.Fatalf("DispatchOnce err = %v", err)
	}
	if sent != 1 || published.Load() != 1 || len(seenKeys) != 1 || seenKeys[0] != "10" {
		t.Fatalf("want only e-reclaim published & sent, got sent=%d published=%d keys=%v", sent, published.Load(), seenKeys)
	}

	reclaimed := store.get("e-reclaim")
	if reclaimed.Status != model.OutboxStatusSent || reclaimed.Attempts != 2 || reclaimed.LockedUntil != nil {
		t.Fatalf("e-reclaim = %+v, want SENT attempts=2 locked_until=nil", reclaimed)
	}

	exhausted := store.get("e-exhausted")
	if exhausted.Status != model.OutboxStatusDead || exhausted.Attempts != 3 || exhausted.LockedUntil != nil || exhausted.LastError == nil {
		t.Fatalf("e-exhausted = %+v, want DEAD attempts=3 locked_until=nil with last_error", exhausted)
	}
}

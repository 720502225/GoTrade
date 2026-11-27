package jobs

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jmoiron/sqlx"

	"gotrade/internal/config"
	"gotrade/internal/order"
)

// Compile-time guarantee that *order.Service satisfies ExpiredOrderCanceler.
var _ ExpiredOrderCanceler = (*order.Service)(nil)

type mockCanceler struct {
	mu      sync.Mutex
	calls   []uint64
	times   []time.Time
	handler func(ctx context.Context, orderID uint64, nowUTC time.Time) (bool, error)
}

func (m *mockCanceler) CancelExpiredOrderByID(ctx context.Context, orderID uint64, nowUTC time.Time) (bool, error) {
	m.mu.Lock()
	m.calls = append(m.calls, orderID)
	m.times = append(m.times, nowUTC)
	fn := m.handler
	m.mu.Unlock()

	if fn != nil {
		return fn(ctx, orderID, nowUTC)
	}
	return true, nil
}

func TestNewTimeoutScannerDefaults(t *testing.T) {
	s := NewTimeoutScanner(nil, &mockCanceler{}, config.Config{})
	if s.interval != defaultTimeoutScanInterval {
		t.Fatalf("expected default interval %v, got %v", defaultTimeoutScanInterval, s.interval)
	}
	if s.batchSize != defaultTimeoutBatchSize {
		t.Fatalf("expected default batchSize %d, got %d", defaultTimeoutBatchSize, s.batchSize)
	}

	custom := NewTimeoutScanner(nil, &mockCanceler{}, config.Config{
		TimeoutScanInterval: 250 * time.Millisecond,
		TimeoutBatchSize:    25,
	})
	if custom.interval != 250*time.Millisecond {
		t.Fatalf("expected custom interval 250ms, got %v", custom.interval)
	}
	if custom.batchSize != 25 {
		t.Fatalf("expected custom batchSize 25, got %d", custom.batchSize)
	}
}

func TestScanOnceCancelsBatchAndSkipsNonExpired(t *testing.T) {
	fixedNow := time.Date(2026, 11, 24, 10, 30, 0, 0, time.FixedZone("UTC+8", 8*3600))
	wantUTC := fixedNow.UTC()

	mc := &mockCanceler{
		handler: func(_ context.Context, orderID uint64, _ time.Time) (bool, error) {
			// Order 20 was concurrently paid/canceled so canceler returns false, nil.
			return orderID != 20, nil
		},
	}

	s := NewTimeoutScanner(nil, mc, config.Config{TimeoutBatchSize: 50})
	s.nowFn = func() time.Time { return fixedNow }

	var gotLimit int
	var gotNow time.Time
	s.listOverdueFn = func(_ context.Context, nowUTC time.Time, limit int) ([]uint64, error) {
		gotNow = nowUTC
		gotLimit = limit
		return []uint64{10, 20, 30}, nil
	}

	canceled, err := s.ScanOnce(context.Background())
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if canceled != 2 {
		t.Fatalf("expected 2 canceled orders, got %d", canceled)
	}
	if gotLimit != 50 {
		t.Fatalf("expected query limit 50, got %d", gotLimit)
	}
	if !gotNow.Equal(wantUTC) || gotNow.Location() != time.UTC {
		t.Fatalf("expected UTC query time %v, got %v (%v)", wantUTC, gotNow, gotNow.Location())
	}

	wantCalls := []uint64{10, 20, 30}
	if len(mc.calls) != len(wantCalls) {
		t.Fatalf("expected calls %v, got %v", wantCalls, mc.calls)
	}
	for i, id := range wantCalls {
		if mc.calls[i] != id {
			t.Fatalf("call[%d]: expected orderID %d, got %d", i, id, mc.calls[i])
		}
		if !mc.times[i].Equal(wantUTC) || mc.times[i].Location() != time.UTC {
			t.Fatalf("call[%d]: expected UTC time %v, got %v", i, wantUTC, mc.times[i])
		}
	}
}

func TestScanOnceIsolatesPerOrderFailure(t *testing.T) {
	errBusyRow := errors.New("lock wait timeout")
	mc := &mockCanceler{
		handler: func(_ context.Context, orderID uint64, _ time.Time) (bool, error) {
			if orderID == 2 {
				return false, errBusyRow
			}
			return true, nil
		},
	}

	s := NewTimeoutScanner(nil, mc, config.Config{TimeoutBatchSize: 10})
	s.listOverdueFn = func(_ context.Context, _ time.Time, _ int) ([]uint64, error) {
		return []uint64{1, 2, 3}, nil
	}

	canceled, err := s.ScanOnce(context.Background())
	if !errors.Is(err, errBusyRow) {
		t.Fatalf("expected joined error wrapping %v, got %v", errBusyRow, err)
	}
	if canceled != 2 {
		t.Fatalf("expected 2 canceled orders despite 1 failure, got %d", canceled)
	}
	if len(mc.calls) != 3 || mc.calls[0] != 1 || mc.calls[1] != 2 || mc.calls[2] != 3 {
		t.Fatalf("expected all 3 orders to be attempted, got %v", mc.calls)
	}
}

func TestScanOnceEmptyAndErrorGuards(t *testing.T) {
	// Nil canceler guard.
	nilCancelerScanner := NewTimeoutScanner(nil, nil, config.Config{})
	if n, err := nilCancelerScanner.ScanOnce(context.Background()); err == nil || n != 0 {
		t.Fatalf("expected error for nil canceler, got (%d, %v)", n, err)
	}

	// Nil DB guard when using default queryOverdueOrderIDs.
	nilDBScanner := NewTimeoutScanner(nil, &mockCanceler{}, config.Config{})
	if n, err := nilDBScanner.ScanOnce(context.Background()); err == nil || n != 0 {
		t.Fatalf("expected error for nil db, got (%d, %v)", n, err)
	}

	// Empty overdue list does not invoke canceler.
	mc := &mockCanceler{}
	emptyScanner := NewTimeoutScanner(nil, mc, config.Config{})
	emptyScanner.listOverdueFn = func(_ context.Context, _ time.Time, _ int) ([]uint64, error) {
		return nil, nil
	}
	if n, err := emptyScanner.ScanOnce(context.Background()); err != nil || n != 0 {
		t.Fatalf("expected (0, nil) for empty batch, got (%d, %v)", n, err)
	}
	if len(mc.calls) != 0 {
		t.Fatalf("expected zero cancel calls for empty batch, got %v", mc.calls)
	}

	// Query failure propagates immediately.
	errQuery := errors.New("mysql connection lost")
	errScanner := NewTimeoutScanner(nil, mc, config.Config{})
	errScanner.listOverdueFn = func(_ context.Context, _ time.Time, _ int) ([]uint64, error) {
		return nil, errQuery
	}
	if n, err := errScanner.ScanOnce(context.Background()); !errors.Is(err, errQuery) || n != 0 {
		t.Fatalf("expected (0, %v), got (%d, %v)", errQuery, n, err)
	}
}

func TestScanOnceStopsPromptlyOnContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	mc := &mockCanceler{
		handler: func(_ context.Context, orderID uint64, _ time.Time) (bool, error) {
			if orderID == 100 {
				cancel()
			}
			return true, nil
		},
	}

	s := NewTimeoutScanner(nil, mc, config.Config{})
	s.listOverdueFn = func(_ context.Context, _ time.Time, _ int) ([]uint64, error) {
		return []uint64{100, 101, 102}, nil
	}

	canceled, err := s.ScanOnce(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if canceled != 1 {
		t.Fatalf("expected 1 canceled before ctx cancel, got %d", canceled)
	}
	if len(mc.calls) != 1 || mc.calls[0] != 100 {
		t.Fatalf("expected loop to stop after order 100, got calls %v", mc.calls)
	}
}

func TestRunTicksAndExitsOnContextCancel(t *testing.T) {
	var scans atomic.Int32
	mc := &mockCanceler{}

	s := NewTimeoutScanner(nil, mc, config.Config{
		TimeoutScanInterval: 10 * time.Millisecond,
		TimeoutBatchSize:    5,
	})
	s.listOverdueFn = func(_ context.Context, _ time.Time, _ int) ([]uint64, error) {
		scans.Add(1)
		return []uint64{42}, nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Run(ctx)
	}()

	deadline := time.Now().Add(500 * time.Millisecond)
	for scans.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()

	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("TimeoutScanner.Run did not exit promptly after context cancel")
	}

	if got := scans.Load(); got < 2 {
		t.Fatalf("expected at least 2 scheduled scans, got %d", got)
	}
}

func TestScanOnceNilNowFnAndNonPositiveBatchSizeGuards(t *testing.T) {
	for _, batchSize := range []int{0, -5} {
		mc := &mockCanceler{}
		var gotLimit int
		var gotNow time.Time
		s := &TimeoutScanner{
			canceler:  mc,
			batchSize: batchSize,
			// nowFn intentionally nil!
			listOverduePageFn: func(_ context.Context, nowUTC time.Time, _ overdueCursor, limit int) ([]overdueOrder, error) {
				gotNow = nowUTC
				gotLimit = limit
				return []overdueOrder{{ID: 77, ExpiresAt: nowUTC.Add(-time.Second)}}, nil
			},
		}

		before := time.Now().UTC().Add(-time.Second)
		canceled, err := s.ScanOnce(context.Background())
		after := time.Now().UTC().Add(time.Second)
		if err != nil {
			t.Fatalf("batchSize=%d: unexpected error %v", batchSize, err)
		}
		if canceled != 1 {
			t.Fatalf("batchSize=%d: canceled = %d, want 1", batchSize, canceled)
		}
		if gotLimit != defaultTimeoutBatchSize {
			t.Fatalf("batchSize=%d: query limit = %d, want default %d", batchSize, gotLimit, defaultTimeoutBatchSize)
		}
		if gotNow.Location() != time.UTC || gotNow.Before(before) || gotNow.After(after) {
			t.Fatalf("batchSize=%d: unexpected fallback nowUTC = %v", batchSize, gotNow)
		}
	}
}

func TestScanOnceCursorPaginationPreventsStarvation(t *testing.T) {
	t0 := time.Date(2026, 11, 24, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(-3 * time.Minute)
	t2 := t0.Add(-2 * time.Minute)
	t3 := t0.Add(-1 * time.Minute)

	// Orders in strict (expires_at ASC, id ASC) order:
	// 100 and 200 share expires_at=t1 and always fail;
	// 50 has a smaller ID than 100/200 but later expires_at=t2 and MUST NOT be skipped!
	type row struct {
		id       uint64
		exp      time.Time
		canceled bool
	}
	dataset := []*row{
		{id: 100, exp: t1},
		{id: 200, exp: t1},
		{id: 50, exp: t2},
		{id: 300, exp: t2},
		{id: 400, exp: t3},
	}

	errPermanent := errors.New("row permanently locked")
	mc := &mockCanceler{
		handler: func(_ context.Context, orderID uint64, _ time.Time) (bool, error) {
			if orderID == 100 || orderID == 200 {
				return false, errPermanent
			}
			for _, r := range dataset {
				if r.id == orderID {
					r.canceled = true
				}
			}
			return true, nil
		},
	}

	s := NewTimeoutScanner(nil, mc, config.Config{TimeoutBatchSize: 2})
	s.nowFn = func() time.Time { return t0 }
	s.listOverduePageFn = func(_ context.Context, nowUTC time.Time, cursor overdueCursor, limit int) ([]overdueOrder, error) {
		var out []overdueOrder
		for _, r := range dataset {
			if r.canceled || r.exp.After(nowUTC) {
				continue
			}
			if cursor.valid {
				after := r.exp.After(cursor.expiresAt) || (r.exp.Equal(cursor.expiresAt) && r.id > cursor.id)
				if !after {
					continue
				}
			}
			out = append(out, overdueOrder{ID: r.id, ExpiresAt: r.exp})
			if len(out) >= limit {
				break
			}
		}
		return out, nil
	}

	// Tick 1: 100 and 200 fail; cursor advances past (t1, 200) and cancels 50 and 300 (full batchSize=2).
	canceled1, err1 := s.ScanOnce(context.Background())
	if !errors.Is(err1, errPermanent) {
		t.Fatalf("tick 1 expected joined error wrapping errPermanent, got %v", err1)
	}
	if canceled1 != 2 {
		t.Fatalf("tick 1 canceled = %d, want 2", canceled1)
	}
	wantTick1Calls := []uint64{100, 200, 50, 300}
	if len(mc.calls) != len(wantTick1Calls) {
		t.Fatalf("tick 1 calls = %v, want %v", mc.calls, wantTick1Calls)
	}
	for i, want := range wantTick1Calls {
		if mc.calls[i] != want {
			t.Fatalf("tick 1 call[%d] = %d, want %d", i, mc.calls[i], want)
		}
	}

	// Tick 2: 100 and 200 still fail, cursor advances and cancels remaining order 400!
	mc.calls = nil
	canceled2, err2 := s.ScanOnce(context.Background())
	if !errors.Is(err2, errPermanent) {
		t.Fatalf("tick 2 expected errPermanent, got %v", err2)
	}
	if canceled2 != 1 {
		t.Fatalf("tick 2 canceled = %d, want 1", canceled2)
	}
	wantTick2Calls := []uint64{100, 200, 400}
	if len(mc.calls) != len(wantTick2Calls) {
		t.Fatalf("tick 2 calls = %v, want %v", mc.calls, wantTick2Calls)
	}
	for i, want := range wantTick2Calls {
		if mc.calls[i] != want {
			t.Fatalf("tick 2 call[%d] = %d, want %d", i, mc.calls[i], want)
		}
	}
}

type fakeScannerSQLState struct {
	mu      sync.Mutex
	queries []string
	args    [][]driver.Value
	pages   [][]overdueOrder
}

type fakeScannerConnector struct{ state *fakeScannerSQLState }

func (c *fakeScannerConnector) Connect(context.Context) (driver.Conn, error) {
	return &fakeScannerConn{state: c.state}, nil
}
func (c *fakeScannerConnector) Driver() driver.Driver { return nil }

type fakeScannerConn struct{ state *fakeScannerSQLState }

func (c *fakeScannerConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unsupported") }
func (c *fakeScannerConn) Close() error                        { return nil }
func (c *fakeScannerConn) Begin() (driver.Tx, error)           { return nil, errors.New("unsupported") }

func (c *fakeScannerConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	idx := len(c.state.queries)
	c.state.queries = append(c.state.queries, query)
	vals := make([]driver.Value, len(args))
	for i, a := range args {
		vals[i] = a.Value
	}
	c.state.args = append(c.state.args, vals)
	var rows []overdueOrder
	if idx < len(c.state.pages) {
		rows = c.state.pages[idx]
	}
	return &fakeOverdueRows{rows: rows}, nil
}

type fakeOverdueRows struct {
	rows []overdueOrder
	idx  int
}

func (r *fakeOverdueRows) Columns() []string { return []string{"id", "expires_at"} }
func (r *fakeOverdueRows) Close() error      { return nil }
func (r *fakeOverdueRows) Next(dest []driver.Value) error {
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	ord := r.rows[r.idx]
	r.idx++
	dest[0] = int64(ord.ID)
	dest[1] = ord.ExpiresAt
	return nil
}

func TestQueryOverdueOrdersSQLCursor(t *testing.T) {
	t0 := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	t1 := t0.Add(-time.Minute)
	t2 := t0.Add(-30 * time.Second)

	state := &fakeScannerSQLState{
		pages: [][]overdueOrder{
			{{ID: 10, ExpiresAt: t1}, {ID: 11, ExpiresAt: t1}},
			{{ID: 12, ExpiresAt: t2}},
		},
	}
	db := sqlx.NewDb(sql.OpenDB(&fakeScannerConnector{state: state}), "mysql")
	defer db.Close()

	mc := &mockCanceler{
		handler: func(_ context.Context, orderID uint64, _ time.Time) (bool, error) {
			if orderID == 10 || orderID == 11 {
				return false, errors.New("busy")
			}
			return true, nil
		},
	}

	s := NewTimeoutScanner(db, mc, config.Config{TimeoutBatchSize: 2})
	s.nowFn = func() time.Time { return t0 }

	canceled, err := s.ScanOnce(context.Background())
	if err == nil || canceled != 1 {
		t.Fatalf("got canceled=%d err=%v, want canceled=1 with joined errors", canceled, err)
	}
	if len(state.queries) != 2 {
		t.Fatalf("expected 2 SQL queries (page 1 + cursor page 2), got %d", len(state.queries))
	}
	if strings.Contains(state.queries[0], "id > ?") {
		t.Fatalf("first page should not include cursor predicate: %s", state.queries[0])
	}
	if !strings.Contains(state.queries[1], "id > ?") {
		t.Fatalf("second page must use cursor predicate: %s", state.queries[1])
	}
	gotArgs := state.args[1]
	if len(gotArgs) != 6 || !gotArgs[0].(time.Time).Equal(t1) || !gotArgs[1].(time.Time).Equal(t0) || gotArgs[4].(int64) != 11 || gotArgs[5].(int64) != 2 {
		t.Fatalf("unexpected cursor query args: %v", gotArgs)
	}
	if fmt.Sprint(mc.calls) != "[10 11 12]" {
		t.Fatalf("calls = %v, want [10 11 12]", mc.calls)
	}
}

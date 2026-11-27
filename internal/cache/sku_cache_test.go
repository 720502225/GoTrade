package cache

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"gotrade/internal/model"
)

// fakeCacheStore is an in-memory thread-safe implementation of cacheStore for unit tests.
type fakeCacheStore struct {
	mu          sync.Mutex
	values      map[string]string
	ttls        map[string]time.Duration
	locks       map[string]string
	getErr      error
	setErr      error
	delErr      error
	lockErr     error
	lockHeld    bool
	getCount    int
	setCount    int
	delCount    int
	unlockCount int
	onGet       func(attempt int, key string)
}

func newFakeCacheStore() *fakeCacheStore {
	return &fakeCacheStore{
		values: make(map[string]string),
		ttls:   make(map[string]time.Duration),
		locks:  make(map[string]string),
	}
}

func (f *fakeCacheStore) Get(_ context.Context, key string) (string, error) {
	f.mu.Lock()
	f.getCount++
	attempt := f.getCount
	hook := f.onGet
	f.mu.Unlock()

	if hook != nil {
		hook(attempt, key)
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	if f.getErr != nil {
		return "", f.getErr
	}
	v, ok := f.values[key]
	if !ok {
		return "", redis.Nil
	}
	return v, nil
}

func (f *fakeCacheStore) Set(_ context.Context, key string, value string, ttl time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.setCount++
	if f.setErr != nil {
		return f.setErr
	}
	f.values[key] = value
	f.ttls[key] = ttl
	return nil
}

func (f *fakeCacheStore) Del(_ context.Context, key string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.delCount++
	if f.delErr != nil {
		return f.delErr
	}
	delete(f.values, key)
	delete(f.ttls, key)
	return nil
}

func (f *fakeCacheStore) AcquireLock(_ context.Context, key string, token string, _ time.Duration) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lockErr != nil {
		return false, f.lockErr
	}
	if f.lockHeld {
		return false, nil
	}
	if _, exists := f.locks[key]; exists {
		return false, nil
	}
	f.locks[key] = token
	return true, nil
}

func (f *fakeCacheStore) ReleaseLock(_ context.Context, key string, token string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.unlockCount++
	if f.locks[key] == token {
		delete(f.locks, key)
	}
	return nil
}

func sampleSKU(id uint64) *model.ProductSKU {
	now := time.Now().UTC().Truncate(time.Millisecond)
	return &model.ProductSKU{
		ID:         id,
		MerchantID: 10,
		Title:      "Flash Mechanical Keyboard",
		PriceFen:   29900,
		Status:     model.SKUStatusOnSale,
		SaleMode:   model.SaleModeFlash,
		Version:    1,
		CreatedAt:  now,
		UpdatedAt:  now,
	}
}

func TestCacheKeys(t *testing.T) {
	tests := []struct {
		name     string
		skuID    uint64
		wantData string
		wantLock string
	}{
		{name: "sku 1", skuID: 1, wantData: "gotrade:sku:v1:1", wantLock: "gotrade:lock:sku:1"},
		{name: "sku 98765", skuID: 98765, wantData: "gotrade:sku:v1:98765", wantLock: "gotrade:lock:sku:98765"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := skuCacheKey(tc.skuID); got != tc.wantData {
				t.Fatalf("skuCacheKey(%d) = %q, want %q", tc.skuID, got, tc.wantData)
			}
			if got := skuLockKey(tc.skuID); got != tc.wantLock {
				t.Fatalf("skuLockKey(%d) = %q, want %q", tc.skuID, got, tc.wantLock)
			}
		})
	}
}

func TestTTLJitterBounds(t *testing.T) {
	tests := []struct {
		name   string
		gen    func() time.Duration
		minTTL time.Duration
		maxTTL time.Duration
	}{
		{
			name:   "sku ttl jitter 300s-360s",
			gen:    nextSKUValueTTL,
			minTTL: 300 * time.Second,
			maxTTL: 360 * time.Second,
		},
		{
			name:   "null sentinel ttl jitter 30s-60s",
			gen:    nextNullValueTTL,
			minTTL: 30 * time.Second,
			maxTTL: 60 * time.Second,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			seen := make(map[time.Duration]struct{})
			for i := 0; i < 500; i++ {
				ttl := tc.gen()
				if ttl < tc.minTTL || ttl > tc.maxTTL {
					t.Fatalf("ttl %v out of bounds [%v, %v]", ttl, tc.minTTL, tc.maxTTL)
				}
				seen[ttl] = struct{}{}
			}
			if len(seen) < 2 {
				t.Fatalf("expected randomized jitter values, got only %d distinct TTL(s)", len(seen))
			}
		})
	}
}

func TestGetSKUDisabledOrNilRedis(t *testing.T) {
	tests := []struct {
		name      string
		enabled   bool
		withStore bool
		dbSKU     *model.ProductSKU
		dbErr     error
		wantErr   error
	}{
		{
			name:      "disabled cache bypasses redis and returns db sku",
			enabled:   false,
			withStore: true,
			dbSKU:     sampleSKU(42),
		},
		{
			name:      "nil redis client queries db directly",
			enabled:   true,
			withStore: false,
			dbSKU:     sampleSKU(43),
		},
		{
			name:      "disabled cache returns ErrNotFound on missing sku",
			enabled:   false,
			withStore: true,
			dbErr:     model.ErrNotFound,
			wantErr:   model.ErrNotFound,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := NewSKUCache(nil, nil, tc.enabled)
			store := newFakeCacheStore()
			if tc.withStore {
				c.store = store
			}
			var dbCalls int
			c.loadDB = func(_ context.Context, skuID uint64) (*model.ProductSKU, error) {
				dbCalls++
				if tc.dbErr != nil {
					return nil, tc.dbErr
				}
				return tc.dbSKU, nil
			}

			got, hit, err := c.GetSKU(context.Background(), 42)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
			if hit {
				t.Fatalf("expected cacheHit=false when cache bypassed")
			}
			if dbCalls != 1 {
				t.Fatalf("expected 1 db call, got %d", dbCalls)
			}
			if store.getCount != 0 {
				t.Fatalf("expected 0 redis calls, got %d", store.getCount)
			}
			if tc.wantErr == nil && (got == nil || got.ID != tc.dbSKU.ID) {
				t.Fatalf("unexpected sku: %+v", got)
			}
		})
	}
}

func TestGetSKUCacheAsideAndNullSentinel(t *testing.T) {
	t.Run("miss populates cache then subsequent read hits", func(t *testing.T) {
		c := NewSKUCache(nil, nil, true)
		store := newFakeCacheStore()
		c.store = store

		var dbCalls int
		c.loadDB = func(_ context.Context, skuID uint64) (*model.ProductSKU, error) {
			dbCalls++
			return sampleSKU(skuID), nil
		}

		sku1, hit1, err := c.GetSKU(context.Background(), 101)
		if err != nil {
			t.Fatalf("first GetSKU failed: %v", err)
		}
		if hit1 {
			t.Fatalf("expected cache miss on first read")
		}
		if sku1.ID != 101 || dbCalls != 1 {
			t.Fatalf("unexpected sku=%+v dbCalls=%d", sku1, dbCalls)
		}
		if ttl := store.ttls[skuCacheKey(101)]; ttl < skuBaseTTL || ttl > skuBaseTTL+skuJitterMax {
			t.Fatalf("cached ttl %v out of expected [300s, 360s] range", ttl)
		}
		if store.unlockCount != 1 {
			t.Fatalf("expected lock to be released once, got %d", store.unlockCount)
		}

		sku2, hit2, err := c.GetSKU(context.Background(), 101)
		if err != nil {
			t.Fatalf("second GetSKU failed: %v", err)
		}
		if !hit2 {
			t.Fatalf("expected cache hit on second read")
		}
		if sku2.ID != 101 || dbCalls != 1 {
			t.Fatalf("expected no additional db call, dbCalls=%d sku=%+v", dbCalls, sku2)
		}
	})

	t.Run("anti-penetration caches null sentinel and returns cacheHit=true with ErrNotFound", func(t *testing.T) {
		c := NewSKUCache(nil, nil, true)
		store := newFakeCacheStore()
		c.store = store

		var dbCalls int
		c.loadDB = func(_ context.Context, _ uint64) (*model.ProductSKU, error) {
			dbCalls++
			return nil, model.ErrNotFound
		}

		sku1, hit1, err := c.GetSKU(context.Background(), 9999)
		if !errors.Is(err, model.ErrNotFound) || sku1 != nil || hit1 {
			t.Fatalf("first read got (%v, %v, %v), want (nil, false, ErrNotFound)", sku1, hit1, err)
		}
		if gotVal := store.values[skuCacheKey(9999)]; gotVal != nullSentinel {
			t.Fatalf("cached sentinel = %q, want %q", gotVal, nullSentinel)
		}
		if ttl := store.ttls[skuCacheKey(9999)]; ttl < nullBaseTTL || ttl > nullBaseTTL+nullJitterMax {
			t.Fatalf("null sentinel ttl %v out of expected [30s, 60s] range", ttl)
		}

		sku2, hit2, err := c.GetSKU(context.Background(), 9999)
		if !errors.Is(err, model.ErrNotFound) || sku2 != nil || !hit2 {
			t.Fatalf("second read got (%v, %v, %v), want (nil, true, ErrNotFound)", sku2, hit2, err)
		}
		if dbCalls != 1 {
			t.Fatalf("expected null cache hit to skip DB, dbCalls=%d", dbCalls)
		}
	})
}

func TestGetSKUSingleflightCoalescing(t *testing.T) {
	c := NewSKUCache(nil, nil, true)
	store := newFakeCacheStore()
	c.store = store

	var dbCalls atomic.Int32
	c.loadDB = func(_ context.Context, skuID uint64) (*model.ProductSKU, error) {
		dbCalls.Add(1)
		time.Sleep(20 * time.Millisecond)
		return sampleSKU(skuID), nil
	}

	const workers = 16
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sku, _, err := c.GetSKU(context.Background(), 500)
			if err != nil {
				errs <- err
				return
			}
			if sku == nil || sku.ID != 500 {
				errs <- errors.New("unexpected sku payload")
			}
		}()
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		t.Fatalf("concurrent GetSKU error: %v", err)
	}
	if got := dbCalls.Load(); got != 1 {
		t.Fatalf("expected singleflight to coalesce into 1 DB query, got %d", got)
	}
}

func TestGetSKUDistributedLockBusyBackoffRetry(t *testing.T) {
	c := NewSKUCache(nil, nil, true)
	c.lockBackoff = 5 * time.Millisecond
	store := newFakeCacheStore()
	store.lockHeld = true

	// Populate the cache on the 2nd retry GET to simulate peer instance finishing rebuild.
	encoded, _ := json.Marshal(sampleSKU(77))
	store.onGet = func(attempt int, key string) {
		if attempt == 3 {
			store.mu.Lock()
			store.values[key] = string(encoded)
			store.mu.Unlock()
		}
	}
	c.store = store

	var dbCalls int
	c.loadDB = func(_ context.Context, skuID uint64) (*model.ProductSKU, error) {
		dbCalls++
		return sampleSKU(skuID), nil
	}

	sku, hit, err := c.GetSKU(context.Background(), 77)
	if err != nil {
		t.Fatalf("GetSKU failed: %v", err)
	}
	if !hit || sku == nil || sku.ID != 77 {
		t.Fatalf("expected cache hit from peer rebuild, got hit=%v sku=%+v", hit, sku)
	}
	if dbCalls != 0 {
		t.Fatalf("expected 0 db calls when peer populates cache during backoff, got %d", dbCalls)
	}

	t.Run("falls back to mysql when lock remains busy and cache stays empty", func(t *testing.T) {
		c2 := NewSKUCache(nil, nil, true)
		c2.lockBackoff = 2 * time.Millisecond
		store2 := newFakeCacheStore()
		store2.lockHeld = true
		c2.store = store2

		var calls int
		c2.loadDB = func(_ context.Context, skuID uint64) (*model.ProductSKU, error) {
			calls++
			return sampleSKU(skuID), nil
		}

		got, hit, err := c2.GetSKU(context.Background(), 78)
		if err != nil {
			t.Fatalf("GetSKU fallback failed: %v", err)
		}
		if hit || got == nil || got.ID != 78 || calls != 1 {
			t.Fatalf("expected db fallback, got sku=%+v hit=%v calls=%d", got, hit, calls)
		}
	})
}

func TestGetSKURedisDegradation(t *testing.T) {
	tests := []struct {
		name    string
		setup   func(s *fakeCacheStore)
		wantHit bool
	}{
		{
			name: "redis get outage degrades cleanly to mysql",
			setup: func(s *fakeCacheStore) {
				s.getErr = errors.New("dial tcp 127.0.0.1:6379: connection refused")
			},
		},
		{
			name: "redis lock outage degrades cleanly to mysql",
			setup: func(s *fakeCacheStore) {
				s.lockErr = errors.New("redis timeout")
			},
		},
		{
			name: "redis set outage still returns db sku",
			setup: func(s *fakeCacheStore) {
				s.setErr = errors.New("redis read-only")
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := NewSKUCache(nil, nil, true)
			store := newFakeCacheStore()
			tc.setup(store)
			c.store = store
			c.loadDB = func(_ context.Context, skuID uint64) (*model.ProductSKU, error) {
				return sampleSKU(skuID), nil
			}

			sku, hit, err := c.GetSKU(context.Background(), 88)
			if err != nil {
				t.Fatalf("expected seamless degradation without error, got %v", err)
			}
			if hit != tc.wantHit || sku == nil || sku.ID != 88 {
				t.Fatalf("unexpected result: sku=%+v hit=%v", sku, hit)
			}
		})
	}
}

func TestInvalidateSKU(t *testing.T) {
	c := NewSKUCache(nil, nil, true)
	store := newFakeCacheStore()
	store.values[skuCacheKey(12)] = `{"id":12}`
	c.store = store

	if err := c.InvalidateSKU(context.Background(), 12); err != nil {
		t.Fatalf("InvalidateSKU failed: %v", err)
	}
	if _, exists := store.values[skuCacheKey(12)]; exists {
		t.Fatalf("expected cache key to be deleted")
	}

	store.delErr = errors.New("redis down")
	if err := c.InvalidateSKU(context.Background(), 12); err == nil {
		t.Fatalf("expected error when redis DEL fails")
	}

	disabled := NewSKUCache(nil, nil, false)
	if err := disabled.InvalidateSKU(context.Background(), 12); err != nil {
		t.Fatalf("disabled cache InvalidateSKU should return nil, got %v", err)
	}
}

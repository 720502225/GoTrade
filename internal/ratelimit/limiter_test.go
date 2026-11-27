package ratelimit

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"gotrade/internal/config"
	"gotrade/internal/httpx"
)

func init() {
	gin.SetMode(gin.TestMode)
}

func TestRateLimitKeys(t *testing.T) {
	if got := userRateLimitKey(42); got != "gotrade:rl:user:42" {
		t.Fatalf("userRateLimitKey(42) = %q, want %q", got, "gotrade:rl:user:42")
	}
	if got := activityRateLimitKey(99); got != "gotrade:rl:sku:99" {
		t.Fatalf("activityRateLimitKey(99) = %q, want %q", got, "gotrade:rl:sku:99")
	}
	if got := activityRateLimitKey(0); got != "gotrade:rl:orders:global" {
		t.Fatalf("activityRateLimitKey(0) = %q, want %q", got, "gotrade:rl:orders:global")
	}
}

func TestLocalTokenBucketRefillAndConcurrency(t *testing.T) {
	now := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	bucket := newLocalTokenBucket(3, clock)

	// Burst of 3 tokens should succeed immediately.
	for i := 0; i < 3; i++ {
		if !bucket.Allow() {
			t.Fatalf("expected token %d to be allowed", i+1)
		}
	}
	// 4th immediate call should be rejected.
	if bucket.Allow() {
		t.Fatalf("expected 4th immediate call to be rejected")
	}

	// Advancing 350ms refills 1.05 tokens at 3 RPS -> 1 request allowed, next rejected.
	advance(350 * time.Millisecond)
	if !bucket.Allow() {
		t.Fatalf("expected 1 token after 350ms refill")
	}
	if bucket.Allow() {
		t.Fatalf("expected bucket empty after consuming refilled token")
	}

	// Concurrent safety test under -race (frozen clock makes exact burst assertion deterministic).
	concurrentBucket := newLocalTokenBucket(20, func() time.Time { return now })
	var allowed atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < 40; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if concurrentBucket.Allow() {
				allowed.Add(1)
			}
		}()
	}
	wg.Wait()
	if got := allowed.Load(); got != 20 {
		t.Fatalf("expected exactly 20 concurrent grants for 20 RPS burst, got %d", got)
	}
}

func TestLimiterRedisDimensionsAndDegradation(t *testing.T) {
	t.Run("redis eval verifies exact dual keys and return codes", func(t *testing.T) {
		cfg := config.Config{
			RateLimitEnabled:       true,
			RateLimitUserRPS:       10,
			RateLimitActivityRPS:   200,
			RateLimitWindowSec:     1,
			RateLimitFallbackLocal: 5,
		}
		l := NewLimiter(nil, cfg)

		var gotKeys []string
		var returnCode int64
		l.evalFn = func(_ context.Context, keys []string, _ ...any) (int64, error) {
			gotKeys = append([]string(nil), keys...)
			return returnCode, nil
		}

		// Allowed with userID + skuID
		returnCode = 1
		ok, reason, err := l.Allow(context.Background(), 7, 88)
		if err != nil || !ok || reason != "" {
			t.Fatalf("expected allow, got ok=%v reason=%q err=%v", ok, reason, err)
		}
		if len(gotKeys) != 2 || gotKeys[0] != "gotrade:rl:user:7" || gotKeys[1] != "gotrade:rl:sku:88" {
			t.Fatalf("unexpected keys: %v", gotKeys)
		}

		// User dimension reject
		returnCode = 0
		ok, reason, err = l.Allow(context.Background(), 7, 88)
		if err != nil || ok || reason == "" {
			t.Fatalf("expected user rejection, got ok=%v reason=%q err=%v", ok, reason, err)
		}

		// Activity/SKU dimension reject with skuID=0 -> global key
		returnCode = -1
		ok, reason, err = l.Allow(context.Background(), 7, 0)
		if err != nil || ok || reason == "" {
			t.Fatalf("expected global rejection, got ok=%v reason=%q err=%v", ok, reason, err)
		}
		if gotKeys[1] != "gotrade:rl:orders:global" {
			t.Fatalf("expected global key when skuID=0, got %q", gotKeys[1])
		}
	})

	t.Run("redis failure seamlessly falls back to local token bucket", func(t *testing.T) {
		now := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
		cfg := config.Config{
			RateLimitEnabled:       true,
			RateLimitUserRPS:       10,
			RateLimitActivityRPS:   200,
			RateLimitWindowSec:     1,
			RateLimitFallbackLocal: 2,
		}
		l := NewLimiter(nil, cfg)
		l.local = newLocalTokenBucket(2, func() time.Time { return now })
		l.evalFn = func(_ context.Context, _ []string, _ ...any) (int64, error) {
			return 0, errors.New("dial tcp 127.0.0.1:6379: i/o timeout")
		}

		for i := 0; i < 2; i++ {
			ok, _, err := l.Allow(context.Background(), 1, 10)
			if err != nil || !ok {
				t.Fatalf("fallback request %d expected allow, got ok=%v err=%v", i+1, ok, err)
			}
		}

		ok, reason, err := l.Allow(context.Background(), 1, 10)
		if err != nil {
			t.Fatalf("fallback reject should not return error, got %v", err)
		}
		if ok || reason == "" {
			t.Fatalf("expected 3rd fallback request rejected, got ok=%v reason=%q", ok, reason)
		}
	})

	t.Run("nil redis client uses local token bucket with empty reason on allow", func(t *testing.T) {
		now := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
		cfg := config.Config{
			RateLimitEnabled:       true,
			RateLimitFallbackLocal: 1,
		}
		l := NewLimiter(nil, cfg)
		l.local = newLocalTokenBucket(1, func() time.Time { return now })

		ok, reason, err := l.Allow(context.Background(), 1, 10)
		if err != nil || !ok || reason != "" {
			t.Fatalf("expected allow with empty reason, got ok=%v reason=%q err=%v", ok, reason, err)
		}

		ok, reason, err = l.Allow(context.Background(), 1, 10)
		if err != nil || ok || reason == "" {
			t.Fatalf("expected second call rejected with non-empty reason, got ok=%v reason=%q err=%v", ok, reason, err)
		}
	})
}

func TestOrderRateLimitMiddlewareBodyPreservationAndRejection(t *testing.T) {
	t.Run("preserves request body and extracts userID and skuId", func(t *testing.T) {
		cfg := config.Config{
			RateLimitEnabled:       true,
			RateLimitUserRPS:       10,
			RateLimitActivityRPS:   50,
			RateLimitWindowSec:     1,
			RateLimitFallbackLocal: 10,
		}
		l := NewLimiter(nil, cfg)

		var capturedKeys []string
		l.evalFn = func(_ context.Context, keys []string, _ ...any) (int64, error) {
			capturedKeys = append([]string(nil), keys...)
			return 1, nil
		}

		r := gin.New()
		var handlerBody []byte
		var parsedReq struct {
			SKUID          uint64 `json:"skuId"`
			Quantity       int    `json:"quantity"`
			ClientPriceFen int64  `json:"clientPriceFen"`
		}

		r.POST("/api/v1/orders",
			l.OrderRateLimitMiddleware(func(_ *gin.Context) uint64 { return 55 }),
			func(c *gin.Context) {
				var err error
				handlerBody, err = io.ReadAll(c.Request.Body)
				if err != nil {
					t.Errorf("downstream read body failed: %v", err)
				}
				_ = json.Unmarshal(handlerBody, &parsedReq)
				c.Status(http.StatusCreated)
			},
		)

		payload := `{"skuId":123,"quantity":2,"clientPriceFen":9900}`
		req := httptest.NewRequest(http.MethodPost, "/api/v1/orders", bytes.NewBufferString(payload))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)

		if w.Code != http.StatusCreated {
			t.Fatalf("status = %d, want %d", w.Code, http.StatusCreated)
		}
		if string(handlerBody) != payload {
			t.Fatalf("downstream body = %q, want exact original %q", string(handlerBody), payload)
		}
		if parsedReq.SKUID != 123 || parsedReq.Quantity != 2 || parsedReq.ClientPriceFen != 9900 {
			t.Fatalf("downstream parsed payload mismatch: %+v", parsedReq)
		}
		if len(capturedKeys) != 2 || capturedKeys[0] != "gotrade:rl:user:55" || capturedKeys[1] != "gotrade:rl:sku:123" {
			t.Fatalf("unexpected rate-limit keys: %v", capturedKeys)
		}
	})

	t.Run("rejects with 429 RATE_LIMITED and aborts downstream handler", func(t *testing.T) {
		cfg := config.Config{
			RateLimitEnabled:       true,
			RateLimitUserRPS:       1,
			RateLimitActivityRPS:   1,
			RateLimitWindowSec:     1,
			RateLimitFallbackLocal: 1,
		}
		l := NewLimiter(nil, cfg)
		l.evalFn = func(_ context.Context, _ []string, _ ...any) (int64, error) {
			return 0, nil
		}

		downstreamCalled := false
		r := gin.New()
		r.POST("/api/v1/orders",
			l.OrderRateLimitMiddleware(func(_ *gin.Context) uint64 { return 9 }),
			func(c *gin.Context) {
				downstreamCalled = true
				c.Status(http.StatusCreated)
			},
		)

		req := httptest.NewRequest(http.MethodPost, "/api/v1/orders", bytes.NewBufferString(`{"skuId":42}`))
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)

		if w.Code != http.StatusTooManyRequests {
			t.Fatalf("status = %d, want %d", w.Code, http.StatusTooManyRequests)
		}
		if downstreamCalled {
			t.Fatalf("downstream handler should not be invoked when rate limited")
		}
		var env httpx.Envelope
		if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil {
			t.Fatalf("invalid json response: %v", err)
		}
		if env.Code != "RATE_LIMITED" || env.Message == "" {
			t.Fatalf("unexpected error envelope: %+v", env)
		}
	})

	t.Run("disabled limiter is a no-op pass-through", func(t *testing.T) {
		cfg := config.Config{
			RateLimitEnabled:       false,
			RateLimitFallbackLocal: 1,
		}
		l := NewLimiter(nil, cfg)

		r := gin.New()
		r.POST("/api/v1/orders",
			l.OrderRateLimitMiddleware(func(_ *gin.Context) uint64 { return 1 }),
			func(c *gin.Context) {
				body, _ := io.ReadAll(c.Request.Body)
				c.Data(http.StatusOK, "application/json", body)
			},
		)

		payload := `{"skuId":77}`
		for i := 0; i < 5; i++ {
			req := httptest.NewRequest(http.MethodPost, "/api/v1/orders", bytes.NewBufferString(payload))
			w := httptest.NewRecorder()
			r.ServeHTTP(w, req)
			if w.Code != http.StatusOK || w.Body.String() != payload {
				t.Fatalf("req %d failed: status=%d body=%q", i+1, w.Code, w.Body.String())
			}
		}
	})

	t.Run("malformed body still restores raw bytes and uses global activity key", func(t *testing.T) {
		cfg := config.Config{
			RateLimitEnabled:     true,
			RateLimitUserRPS:     10,
			RateLimitActivityRPS: 10,
			RateLimitWindowSec:   1,
		}
		l := NewLimiter(nil, cfg)

		var capturedKeys []string
		l.evalFn = func(_ context.Context, keys []string, _ ...any) (int64, error) {
			capturedKeys = append([]string(nil), keys...)
			return 1, nil
		}

		r := gin.New()
		var gotRaw string
		r.POST("/api/v1/orders",
			l.OrderRateLimitMiddleware(func(_ *gin.Context) uint64 { return 3 }),
			func(c *gin.Context) {
				b, _ := io.ReadAll(c.Request.Body)
				gotRaw = string(b)
				c.Status(http.StatusBadRequest)
			},
		)

		raw := `{not-valid-json`
		req := httptest.NewRequest(http.MethodPost, "/api/v1/orders", bytes.NewBufferString(raw))
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)

		if gotRaw != raw {
			t.Fatalf("restored body = %q, want %q", gotRaw, raw)
		}
		if len(capturedKeys) != 2 || capturedKeys[1] != "gotrade:rl:orders:global" {
			t.Fatalf("expected global key on malformed json, got %v", capturedKeys)
		}
	})

	t.Run("rejects oversized body (>64 KiB) with 413 PAYLOAD_TOO_LARGE without reading unbounded stream", func(t *testing.T) {
		cfg := config.Config{
			RateLimitEnabled:       true,
			RateLimitUserRPS:       10,
			RateLimitActivityRPS:   50,
			RateLimitWindowSec:     1,
			RateLimitFallbackLocal: 10,
		}
		l := NewLimiter(nil, cfg)

		evalCalled := false
		l.evalFn = func(_ context.Context, _ []string, _ ...any) (int64, error) {
			evalCalled = true
			return 1, nil
		}

		downstreamCalled := false
		r := gin.New()
		r.POST("/api/v1/orders",
			l.OrderRateLimitMiddleware(func(_ *gin.Context) uint64 { return 11 }),
			func(c *gin.Context) {
				downstreamCalled = true
				c.Status(http.StatusCreated)
			},
		)

		// Simulate a 10 MiB streaming payload and count bytes actually consumed.
		const totalStreamBytes = 10 << 20
		countingReader := &countingRepeatingReader{
			remaining: totalStreamBytes,
			fillByte:  'a',
		}
		req := httptest.NewRequest(http.MethodPost, "/api/v1/orders", countingReader)
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)

		if w.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("status = %d, want %d", w.Code, http.StatusRequestEntityTooLarge)
		}
		if downstreamCalled {
			t.Fatalf("downstream handler must not be called for oversized body")
		}
		if evalCalled {
			t.Fatalf("rate limiter eval should not run when body exceeds limit")
		}
		if countingReader.bytesRead > maxOrderBodyBytes+1 {
			t.Fatalf("read %d bytes from stream, must cap at %d to prevent OOM", countingReader.bytesRead, maxOrderBodyBytes+1)
		}

		var env httpx.Envelope
		if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil {
			t.Fatalf("invalid json response: %v", err)
		}
		if env.Code != "PAYLOAD_TOO_LARGE" || env.Message != "request body too large" {
			t.Fatalf("unexpected error envelope: %+v", env)
		}
	})

	t.Run("accepts body at exact 64 KiB boundary and preserves payload", func(t *testing.T) {
		cfg := config.Config{
			RateLimitEnabled:       true,
			RateLimitUserRPS:       10,
			RateLimitActivityRPS:   50,
			RateLimitWindowSec:     1,
			RateLimitFallbackLocal: 10,
		}
		l := NewLimiter(nil, cfg)

		var capturedKeys []string
		l.evalFn = func(_ context.Context, keys []string, _ ...any) (int64, error) {
			capturedKeys = append([]string(nil), keys...)
			return 1, nil
		}

		var gotLen int
		r := gin.New()
		r.POST("/api/v1/orders",
			l.OrderRateLimitMiddleware(func(_ *gin.Context) uint64 { return 22 }),
			func(c *gin.Context) {
				b, _ := io.ReadAll(c.Request.Body)
				gotLen = len(b)
				c.Status(http.StatusCreated)
			},
		)

		prefix := `{"skuId":321,"pad":"`
		suffix := `"}`
		padLen := maxOrderBodyBytes - len(prefix) - len(suffix)
		payload := make([]byte, 0, maxOrderBodyBytes)
		payload = append(payload, prefix...)
		payload = append(payload, bytes.Repeat([]byte("x"), padLen)...)
		payload = append(payload, suffix...)
		if len(payload) != maxOrderBodyBytes {
			t.Fatalf("test setup error: payload len = %d, want %d", len(payload), maxOrderBodyBytes)
		}

		req := httptest.NewRequest(http.MethodPost, "/api/v1/orders", bytes.NewReader(payload))
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)

		if w.Code != http.StatusCreated {
			t.Fatalf("status = %d, want %d (body=%s)", w.Code, http.StatusCreated, w.Body.String())
		}
		if gotLen != maxOrderBodyBytes {
			t.Fatalf("downstream body length = %d, want %d", gotLen, maxOrderBodyBytes)
		}
		if len(capturedKeys) != 2 || capturedKeys[1] != "gotrade:rl:sku:321" {
			t.Fatalf("unexpected keys for 64 KiB payload: %v", capturedKeys)
		}
	})
}

type countingRepeatingReader struct {
	remaining int
	bytesRead int
	fillByte  byte
}

func (r *countingRepeatingReader) Read(p []byte) (int, error) {
	if r.remaining <= 0 {
		return 0, io.EOF
	}
	n := len(p)
	if n > r.remaining {
		n = r.remaining
	}
	for i := 0; i < n; i++ {
		p[i] = r.fillByte
	}
	r.remaining -= n
	r.bytesRead += n
	return n, nil
}

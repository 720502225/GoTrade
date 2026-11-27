package ratelimit

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"

	"gotrade/internal/config"
	"gotrade/internal/httpx"
	"gotrade/internal/model"
)

const (
	userKeyPrefix        = "gotrade:rl:user:"
	skuKeyPrefix         = "gotrade:rl:sku:"
	globalOrdersKey      = "gotrade:rl:orders:global"
	defaultWindowSec     = 1
	defaultFallbackLocal = 100
	minBucketTTLMs       = 2000
	maxOrderBodyBytes    = 64 << 10
)

// tokenBucketLuaScript performs a dual-dimension atomic token bucket check in O(1) memory.
// Both user and activity/SKU dimensions are verified before deducting 1 token from either,
// avoiding cross-dimension token burn on rejected requests and cutting Redis RTTs in half.
//
// Return codes:
//
//	 1 -> allowed (1 token consumed from each active bucket)
//	 0 -> rejected by user dimension
//	-1 -> rejected by activity/SKU (or global) dimension
var tokenBucketLuaScript = redis.NewScript(`
local t = redis.call("TIME")
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local user_key = KEYS[1]
local act_key  = KEYS[2]

local user_cap  = tonumber(ARGV[1])
local user_rate = tonumber(ARGV[2])
local act_cap   = tonumber(ARGV[3])
local act_rate  = tonumber(ARGV[4])
local ttl_ms    = tonumber(ARGV[5])

local function load_tokens(key, cap, rate)
	local data = redis.call("HMGET", key, "tokens", "ts")
	local tokens = tonumber(data[1])
	local last_ts = tonumber(data[2])
	if tokens == nil or last_ts == nil then
		return cap
	end
	local elapsed = now_ms - last_ts
	if elapsed > 0 then
		tokens = math.min(cap, tokens + elapsed * rate)
	end
	return tokens
end

local check_user = (user_key ~= nil and user_key ~= "" and user_cap > 0)
local check_act  = (act_key ~= nil and act_key ~= "" and act_cap > 0)

local user_tokens = 0
if check_user then
	user_tokens = load_tokens(user_key, user_cap, user_rate)
	if user_tokens < 1 then
		return 0
	end
end

local act_tokens = 0
if check_act then
	act_tokens = load_tokens(act_key, act_cap, act_rate)
	if act_tokens < 1 then
		return -1
	end
end

if check_user then
	local next_user = math.max(0, user_tokens - 1)
	redis.call("HSET", user_key, "tokens", string.format("%.6f", next_user), "ts", now_ms)
	redis.call("PEXPIRE", user_key, ttl_ms)
end

if check_act then
	local next_act = math.max(0, act_tokens - 1)
	redis.call("HSET", act_key, "tokens", string.format("%.6f", next_act), "ts", now_ms)
	redis.call("PEXPIRE", act_key, ttl_ms)
end

return 1
`)

// localTokenBucket is a thread-safe in-process token bucket used as a degraded-mode
// safety net whenever Redis is unavailable or times out.
type localTokenBucket struct {
	mu           sync.Mutex
	capacity     float64
	refillPerSec float64
	tokens       float64
	lastRefill   time.Time
	nowFn        func() time.Time
}

func newLocalTokenBucket(rps int, nowFn func() time.Time) *localTokenBucket {
	if rps <= 0 {
		rps = defaultFallbackLocal
	}
	if nowFn == nil {
		nowFn = time.Now
	}
	capFloat := float64(rps)
	return &localTokenBucket{
		capacity:     capFloat,
		refillPerSec: capFloat,
		tokens:       capFloat,
		nowFn:        nowFn,
	}
}

func (b *localTokenBucket) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	now := b.nowFn()
	if !b.lastRefill.IsZero() {
		elapsed := now.Sub(b.lastRefill).Seconds()
		if elapsed > 0 {
			b.tokens = math.Min(b.capacity, b.tokens+elapsed*b.refillPerSec)
		}
	}
	b.lastRefill = now

	if b.tokens >= 1.0 {
		b.tokens -= 1.0
		return true
	}
	return false
}

// Limiter enforces dual-dimension (user + SKU/global) atomic token bucket rate limits
// backed by Redis Lua, with automatic degradation to a local in-process token bucket.
type Limiter struct {
	rdb    *redis.Client
	cfg    config.Config
	local  *localTokenBucket
	evalFn func(ctx context.Context, keys []string, args ...any) (int64, error)
}

// NewLimiter constructs a dual-dimension rate limiter with local fallback protection.
func NewLimiter(rdb *redis.Client, cfg config.Config) *Limiter {
	if cfg.RateLimitWindowSec <= 0 {
		cfg.RateLimitWindowSec = defaultWindowSec
	}
	fallbackRPS := cfg.RateLimitFallbackLocal
	if fallbackRPS <= 0 {
		fallbackRPS = defaultFallbackLocal
	}

	l := &Limiter{
		rdb:   rdb,
		cfg:   cfg,
		local: newLocalTokenBucket(fallbackRPS, time.Now),
	}
	if rdb != nil {
		l.evalFn = func(ctx context.Context, keys []string, args ...any) (int64, error) {
			return tokenBucketLuaScript.Run(ctx, rdb, keys, args...).Int64()
		}
	}
	return l
}

// Allow checks both user-level and SKU/global-level token buckets atomically.
// When Redis fails (network error / timeout / nil client), it degrades seamlessly
// to the in-process local token bucket so ordering stays available while MySQL stays protected.
func (l *Limiter) Allow(ctx context.Context, userID uint64, skuID uint64) (allowed bool, reason string, err error) {
	if l == nil || !l.cfg.RateLimitEnabled {
		return true, "", nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	if l.evalFn == nil {
		if !l.allowLocal() {
			return false, l.localRejectReason(true), nil
		}
		return true, "", nil
	}

	userKey := ""
	userCap := 0
	if userID > 0 && l.cfg.RateLimitUserRPS > 0 {
		userKey = userRateLimitKey(userID)
		userCap = l.cfg.RateLimitUserRPS
	}

	actKey := activityRateLimitKey(skuID)
	actCap := l.cfg.RateLimitActivityRPS
	if actCap < 0 {
		actCap = 0
	}

	windowMs := float64(l.cfg.RateLimitWindowSec * 1000)
	userRatePerMs := float64(userCap) / windowMs
	actRatePerMs := float64(actCap) / windowMs
	ttlMs := int64(l.cfg.RateLimitWindowSec) * 2000
	if ttlMs < minBucketTTLMs {
		ttlMs = minBucketTTLMs
	}

	res, evalErr := l.evalFn(
		ctx,
		[]string{userKey, actKey},
		userCap,
		fmt.Sprintf("%.9f", userRatePerMs),
		actCap,
		fmt.Sprintf("%.9f", actRatePerMs),
		ttlMs,
	)
	if evalErr != nil {
		log.Printf("WARN: redis rate limit eval failed user_id=%d sku_id=%d err=%v, falling back to local limiter", userID, skuID, evalErr)
		ok := l.allowLocal()
		if !ok {
			return false, l.localRejectReason(true), nil
		}
		return true, "", nil
	}

	switch res {
	case 1:
		return true, "", nil
	case 0:
		return false, fmt.Sprintf("user %d rate limit exceeded", userID), nil
	case -1:
		if skuID > 0 {
			return false, fmt.Sprintf("sku %d rate limit exceeded", skuID), nil
		}
		return false, "global order rate limit exceeded", nil
	default:
		log.Printf("WARN: unexpected redis rate limit result=%d, falling back to local limiter", res)
		if !l.allowLocal() {
			return false, l.localRejectReason(true), nil
		}
		return true, "", nil
	}
}

func (l *Limiter) allowLocal() bool {
	return l.local.Allow()
}

func (l *Limiter) localRejectReason(degraded bool) string {
	if degraded {
		return "rate limit exceeded (local fallback)"
	}
	return "rate limit exceeded"
}

// OrderRateLimitMiddleware enforces dual-dimension order creation rate limiting.
// It peeks skuId from the JSON request body and restores c.Request.Body so downstream
// handlers can bind the original body without data loss.
func (l *Limiter) OrderRateLimitMiddleware(getUserID func(*gin.Context) uint64) gin.HandlerFunc {
	if l == nil || !l.cfg.RateLimitEnabled {
		return func(c *gin.Context) {
			c.Next()
		}
	}

	return func(c *gin.Context) {
		var userID uint64
		if getUserID != nil {
			userID = getUserID(c)
		}

		skuID, tooLarge := peekSKUIDFromBody(c.Request)
		if tooLarge {
			httpx.AbortError(c, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "request body too large")
			return
		}

		allowed, reason, err := l.Allow(c.Request.Context(), userID, skuID)
		if err != nil {
			log.Printf("WARN: order rate limit error user_id=%d sku_id=%d err=%v", userID, skuID, err)
		}
		if !allowed {
			if reason == "" {
				reason = model.ErrRateLimited.Error()
			}
			httpx.AbortError(c, http.StatusTooManyRequests, "RATE_LIMITED", reason)
			return
		}

		c.Next()
	}
}

func peekSKUIDFromBody(req *http.Request) (uint64, bool) {
	if req == nil || req.Body == nil {
		return 0, false
	}

	origBody := req.Body
	body, err := io.ReadAll(io.LimitReader(origBody, maxOrderBodyBytes+1))
	_ = origBody.Close()

	if len(body) > maxOrderBodyBytes {
		return 0, true
	}

	// Restore request body so downstream handlers receive the exact payload.
	req.Body = io.NopCloser(bytes.NewBuffer(body))

	if err != nil || len(body) == 0 {
		return 0, false
	}

	var peek struct {
		SKUID uint64 `json:"skuId"`
	}
	if json.Unmarshal(body, &peek) != nil {
		return 0, false
	}
	return peek.SKUID, false
}

func userRateLimitKey(userID uint64) string {
	return userKeyPrefix + strconv.FormatUint(userID, 10)
}

func activityRateLimitKey(skuID uint64) string {
	if skuID == 0 {
		return globalOrdersKey
	}
	return skuKeyPrefix + strconv.FormatUint(skuID, 10)
}

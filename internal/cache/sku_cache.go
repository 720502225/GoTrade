package cache

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"strconv"
	"time"

	"github.com/jmoiron/sqlx"
	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/singleflight"

	"gotrade/internal/model"
)

const (
	skuKeyPrefix   = "gotrade:sku:v1:"
	lockKeyPrefix  = "gotrade:lock:sku:"
	nullSentinel   = "__NULL__"
	skuBaseTTL     = 300 * time.Second
	skuJitterMax   = 60 * time.Second
	nullBaseTTL    = 30 * time.Second
	nullJitterMax  = 30 * time.Second
	defaultLockTTL = 3000 * time.Millisecond
	lockRetries    = 2
	lockBackoff    = 25 * time.Millisecond
	rebuildTimeout = 5 * time.Second
	unlockTimeout  = 1 * time.Second
)

const selectSKUByIDSQL = `
SELECT id, merchant_id, title, price_fen, status, sale_mode, sale_start_at, sale_end_at, version, created_at, updated_at
FROM product_sku
WHERE id = ?`

// unlockLuaScript atomically verifies lock ownership before deleting the lock key
// so a slow rebuild can never accidentally release another instance's mutex.
var unlockLuaScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
	return redis.call("DEL", KEYS[1])
end
return 0
`)

// cacheStore abstracts Redis operations so unit tests can exercise cache-aside,
// null caching, singleflight, distributed lock contention, and Redis degradation
// without requiring a live Redis server.
type cacheStore interface {
	Get(ctx context.Context, key string) (string, error)
	Set(ctx context.Context, key string, value string, ttl time.Duration) error
	Del(ctx context.Context, key string) error
	AcquireLock(ctx context.Context, key string, token string, ttl time.Duration) (bool, error)
	ReleaseLock(ctx context.Context, key string, token string) error
}

type redisCacheStore struct {
	rdb *redis.Client
}

func (s *redisCacheStore) Get(ctx context.Context, key string) (string, error) {
	return s.rdb.Get(ctx, key).Result()
}

func (s *redisCacheStore) Set(ctx context.Context, key string, value string, ttl time.Duration) error {
	return s.rdb.Set(ctx, key, value, ttl).Err()
}

func (s *redisCacheStore) Del(ctx context.Context, key string) error {
	return s.rdb.Del(ctx, key).Err()
}

func (s *redisCacheStore) AcquireLock(ctx context.Context, key string, token string, ttl time.Duration) (bool, error) {
	// Explicit SET <key> <token> NX PX <ms> for distributed hot-key rebuild protection.
	err := s.rdb.Do(ctx, "SET", key, token, "NX", "PX", ttl.Milliseconds()).Err()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

func (s *redisCacheStore) ReleaseLock(ctx context.Context, key string, token string) error {
	return unlockLuaScript.Run(ctx, s.rdb, []string{key}, token).Err()
}

type sfResult struct {
	sku      *model.ProductSKU
	cacheHit bool
}

// SKUCache implements Redis Cache Aside for static ProductSKU metadata only.
// Live inventory is intentionally excluded (static/dynamic separation).
type SKUCache struct {
	db      *sqlx.DB
	rdb     *redis.Client
	enabled bool

	store       cacheStore
	sf          singleflight.Group
	loadDB      func(ctx context.Context, skuID uint64) (*model.ProductSKU, error)
	lockTTL     time.Duration
	lockRetries int
	lockBackoff time.Duration
}

// NewSKUCache constructs a cache-aside reader/invalidator for ProductSKU metadata.
func NewSKUCache(db *sqlx.DB, rdb *redis.Client, enabled bool) *SKUCache {
	c := &SKUCache{
		db:          db,
		rdb:         rdb,
		enabled:     enabled,
		lockTTL:     defaultLockTTL,
		lockRetries: lockRetries,
		lockBackoff: lockBackoff,
	}
	if rdb != nil {
		c.store = &redisCacheStore{rdb: rdb}
	}
	c.loadDB = c.querySKUFromDB
	return c
}

// GetSKU fetches static ProductSKU metadata via Cache Aside with anti-penetration
// (null sentinel caching), anti-avalanche (random TTL jitter), anti-breakdown
// (in-process singleflight + distributed Redis mutex), and graceful MySQL degradation.
func (c *SKUCache) GetSKU(ctx context.Context, skuID uint64) (*model.ProductSKU, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	if !c.enabled || c.store == nil {
		sku, err := c.loadDB(ctx, skuID)
		if err != nil {
			return nil, false, err
		}
		return sku, false, nil
	}

	dataKey := skuCacheKey(skuID)
	sku, found, err := c.readCache(ctx, dataKey)
	if err != nil {
		if errors.Is(err, model.ErrNotFound) && found {
			return nil, true, model.ErrNotFound
		}
		// Do not hammer MySQL if the caller already canceled the request.
		if ctx.Err() != nil {
			return nil, false, ctx.Err()
		}
		log.Printf("WARN: sku cache redis get failed sku_id=%d err=%v, degrading to mysql", skuID, err)
		dbSKU, dbErr := c.loadDB(ctx, skuID)
		if dbErr != nil {
			return nil, false, dbErr
		}
		return dbSKU, false, nil
	}
	if found {
		return sku, true, nil
	}

	// Cache miss: coalesce concurrent in-process rebuilds for the same SKU.
	sfKey := strconv.FormatUint(skuID, 10)
	v, err, _ := c.sf.Do(sfKey, func() (any, error) {
		sfCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), rebuildTimeout)
		defer cancel()
		return c.rebuildSKU(sfCtx, skuID)
	})
	if err != nil {
		if res, ok := v.(sfResult); ok && errors.Is(err, model.ErrNotFound) {
			return nil, res.cacheHit, model.ErrNotFound
		}
		return nil, false, err
	}

	res := v.(sfResult)
	return cloneSKU(res.sku), res.cacheHit, nil
}

// InvalidateSKU best-effort deletes the cached ProductSKU entry from Redis.
// Callers should log any returned error and continue without failing writes.
func (c *SKUCache) InvalidateSKU(ctx context.Context, skuID uint64) error {
	if !c.enabled || c.store == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := c.store.Del(ctx, skuCacheKey(skuID)); err != nil {
		return fmt.Errorf("invalidate sku cache sku_id=%d: %w", skuID, err)
	}
	return nil
}

func (c *SKUCache) rebuildSKU(ctx context.Context, skuID uint64) (sfResult, error) {
	dataKey := skuCacheKey(skuID)
	lockKey := skuLockKey(skuID)
	token := generateLockToken()

	acquired, lockErr := c.store.AcquireLock(ctx, lockKey, token, c.lockTTL)
	if lockErr != nil {
		log.Printf("WARN: sku cache redis lock failed sku_id=%d err=%v, degrading to mysql", skuID, lockErr)
		sku, err := c.loadDB(ctx, skuID)
		if err != nil {
			return sfResult{}, err
		}
		return sfResult{sku: sku, cacheHit: false}, nil
	}

	if acquired {
		defer func() {
			unlockCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), unlockTimeout)
			defer cancel()
			if err := c.store.ReleaseLock(unlockCtx, lockKey, token); err != nil {
				log.Printf("WARN: sku cache redis unlock failed sku_id=%d err=%v", skuID, err)
			}
		}()

		// Double-check cache in case another instance populated it just before we acquired the lock.
		if sku, found, err := c.readCache(ctx, dataKey); err == nil && found {
			return sfResult{sku: sku, cacheHit: true}, nil
		} else if errors.Is(err, model.ErrNotFound) && found {
			return sfResult{sku: nil, cacheHit: true}, model.ErrNotFound
		} else if err != nil {
			log.Printf("WARN: sku cache double-check get failed sku_id=%d err=%v, querying mysql", skuID, err)
		}

		sku, err := c.loadDB(ctx, skuID)
		if err != nil {
			if errors.Is(err, model.ErrNotFound) {
				// Anti-penetration: cache short-lived null sentinel for missing SKU IDs.
				if setErr := c.store.Set(ctx, dataKey, nullSentinel, nextNullValueTTL()); setErr != nil {
					log.Printf("WARN: sku cache set null sentinel failed sku_id=%d err=%v", skuID, setErr)
				}
				return sfResult{sku: nil, cacheHit: false}, model.ErrNotFound
			}
			return sfResult{}, err
		}

		payload, marshalErr := json.Marshal(sku)
		if marshalErr != nil {
			log.Printf("WARN: sku cache marshal failed sku_id=%d err=%v", skuID, marshalErr)
			return sfResult{sku: sku, cacheHit: false}, nil
		}
		if setErr := c.store.Set(ctx, dataKey, string(payload), nextSKUValueTTL()); setErr != nil {
			log.Printf("WARN: sku cache redis set failed sku_id=%d err=%v", skuID, setErr)
		}
		return sfResult{sku: sku, cacheHit: false}, nil
	}

	// Lock is held by another instance: brief backoff retry + double-check cache before DB fallback.
	for i := 0; i < c.lockRetries; i++ {
		select {
		case <-ctx.Done():
			return sfResult{}, ctx.Err()
		case <-time.After(c.lockBackoff):
		}

		sku, found, err := c.readCache(ctx, dataKey)
		if err != nil {
			if errors.Is(err, model.ErrNotFound) && found {
				return sfResult{sku: nil, cacheHit: true}, model.ErrNotFound
			}
			log.Printf("WARN: sku cache backoff retry get failed sku_id=%d err=%v, degrading to mysql", skuID, err)
			break
		}
		if found {
			return sfResult{sku: sku, cacheHit: true}, nil
		}
	}

	// Still not populated (or Redis degraded during retry): fall back directly to MySQL.
	sku, err := c.loadDB(ctx, skuID)
	if err != nil {
		return sfResult{}, err
	}
	return sfResult{sku: sku, cacheHit: false}, nil
}

// readCache reads and decodes a cached ProductSKU or null sentinel.
// Return values:
//   - (sku, true, nil)                -> valid SKU cache hit
//   - (nil, true, model.ErrNotFound)  -> null sentinel cache hit (anti-penetration)
//   - (nil, false, nil)               -> cache miss (or corrupt entry treated as miss)
//   - (nil, false, err)               -> Redis error (caller degrades to MySQL)
func (c *SKUCache) readCache(ctx context.Context, key string) (*model.ProductSKU, bool, error) {
	raw, err := c.store.Get(ctx, key)
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return nil, false, nil
		}
		return nil, false, err
	}

	if raw == nullSentinel {
		return nil, true, model.ErrNotFound
	}

	var sku model.ProductSKU
	if err := json.Unmarshal([]byte(raw), &sku); err != nil {
		log.Printf("WARN: sku cache corrupt json key=%s err=%v, treating as miss", key, err)
		return nil, false, nil
	}
	return &sku, true, nil
}

func (c *SKUCache) querySKUFromDB(ctx context.Context, skuID uint64) (*model.ProductSKU, error) {
	if c.db == nil {
		return nil, errors.New("sku cache: mysql db is nil")
	}
	var sku model.ProductSKU
	if err := c.db.GetContext(ctx, &sku, selectSKUByIDSQL, skuID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, model.ErrNotFound
		}
		return nil, fmt.Errorf("query product_sku id=%d: %w", skuID, err)
	}
	return &sku, nil
}

func skuCacheKey(skuID uint64) string {
	return skuKeyPrefix + strconv.FormatUint(skuID, 10)
}

func skuLockKey(skuID uint64) string {
	return lockKeyPrefix + strconv.FormatUint(skuID, 10)
}

func nextSKUValueTTL() time.Duration {
	return skuBaseTTL + randDurationInclusive(skuJitterMax)
}

func nextNullValueTTL() time.Duration {
	return nullBaseTTL + randDurationInclusive(nullJitterMax)
}

func randDurationInclusive(max time.Duration) time.Duration {
	if max <= 0 {
		return 0
	}
	return time.Duration(rand.Int64N(int64(max) + 1))
}

func generateLockToken() string {
	return fmt.Sprintf("%d-%016x", time.Now().UnixNano(), rand.Uint64())
}

func cloneSKU(s *model.ProductSKU) *model.ProductSKU {
	if s == nil {
		return nil
	}
	cp := *s
	if s.SaleStartAt != nil {
		t := *s.SaleStartAt
		cp.SaleStartAt = &t
	}
	if s.SaleEndAt != nil {
		t := *s.SaleEndAt
		cp.SaleEndAt = &t
	}
	return &cp
}

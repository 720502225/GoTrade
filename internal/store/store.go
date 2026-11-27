package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

const (
	mysqlPingTimeout  = 5 * time.Second
	redisPingTimeout  = 2 * time.Second
	kafkaAdminTimeout = 5 * time.Second
	healthTimeout     = 2 * time.Second
)

// NewMySQL opens a MySQL connection pool configured for high-concurrency OLTP
// workloads and verifies connectivity with a 5-second ping timeout.
func NewMySQL(dsn string) (*sqlx.DB, error) {
	db, err := sqlx.Open("mysql", dsn)
	if err != nil {
		return nil, fmt.Errorf("open mysql: %w", err)
	}

	db.SetMaxOpenConns(80)
	db.SetMaxIdleConns(20)
	db.SetConnMaxLifetime(5 * time.Minute)

	ctx, cancel := context.WithTimeout(context.Background(), mysqlPingTimeout)
	defer cancel()

	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("ping mysql: %w", err)
	}
	return db, nil
}

func newRedisClient(addr, password string) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:         addr,
		Password:     password,
		PoolSize:     80,
		MinIdleConns: 10,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  1 * time.Second,
		WriteTimeout: 1 * time.Second,
	})
}

// NewRedis creates a pooled Redis client and pings Redis before returning.
// If the initial ping fails, the client is closed and an error is returned.
func NewRedis(addr, password string) (*redis.Client, error) {
	rdb := newRedisClient(addr, password)

	ctx, cancel := context.WithTimeout(context.Background(), redisPingTimeout)
	defer cancel()

	if err := rdb.Ping(ctx).Err(); err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("ping redis: %w", err)
	}
	return rdb, nil
}

// NewRedisBestEffort creates a pooled Redis client and performs an initial ping,
// returning the usable client alongside any initial ping error so callers can
// start in degraded mode and recover automatically when Redis comes back.
func NewRedisBestEffort(addr, password string) (*redis.Client, error) {
	rdb := newRedisClient(addr, password)

	ctx, cancel := context.WithTimeout(context.Background(), redisPingTimeout)
	defer cancel()

	if err := rdb.Ping(ctx).Err(); err != nil {
		return rdb, fmt.Errorf("ping redis: %w", err)
	}
	return rdb, nil
}

// EnsureKafkaTopic idempotently creates the given Kafka topic with the specified
// partition count (replication factor 1 for single-broker local/dev clusters).
// TopicAlreadyExists is treated as success.
func EnsureKafkaTopic(ctx context.Context, brokers []string, topic string, partitions int32) error {
	clean := cleanBrokers(brokers)
	if len(clean) == 0 {
		return errors.New("kafka brokers must not be empty")
	}
	topic = strings.TrimSpace(topic)
	if topic == "" {
		return errors.New("kafka topic must not be empty")
	}
	if partitions <= 0 {
		partitions = 1
	}
	if ctx == nil {
		ctx = context.Background()
	}

	cl, err := kgo.NewClient(kgo.SeedBrokers(clean...))
	if err != nil {
		return fmt.Errorf("create kafka admin client: %w", err)
	}
	defer cl.Close()

	adm := kadm.NewClient(cl)
	tctx, cancel := context.WithTimeout(ctx, kafkaAdminTimeout)
	defer cancel()

	resp, err := adm.CreateTopic(tctx, partitions, 1, nil, topic)
	if err != nil {
		if errors.Is(err, kerr.TopicAlreadyExists) {
			return nil
		}
		return fmt.Errorf("create kafka topic %q: %w", topic, err)
	}
	if resp.Err != nil && !errors.Is(resp.Err, kerr.TopicAlreadyExists) {
		return fmt.Errorf("create kafka topic %q: %w", topic, resp.Err)
	}
	return nil
}

// NewKafkaProducer builds a franz-go producer client requiring AllISRAcks
// with auto-topic creation enabled.
func NewKafkaProducer(brokers []string) (*kgo.Client, error) {
	clean := cleanBrokers(brokers)
	if len(clean) == 0 {
		return nil, errors.New("kafka brokers must not be empty")
	}

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(clean...),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		kgo.AllowAutoTopicCreation(),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka producer: %w", err)
	}
	return cl, nil
}

// CheckHealth probes MySQL, Redis, and Kafka metadata reachability with short
// 2-second timeouts per dependency and returns a status map ("ok" or "down: ...").
func CheckHealth(ctx context.Context, db *sqlx.DB, rdb *redis.Client, brokers []string) map[string]string {
	if ctx == nil {
		ctx = context.Background()
	}

	status := map[string]string{
		"mysql": "ok",
		"redis": "ok",
		"kafka": "ok",
	}

	if db == nil {
		status["mysql"] = "down: not initialized"
	} else {
		mctx, cancel := context.WithTimeout(ctx, healthTimeout)
		if err := db.PingContext(mctx); err != nil {
			status["mysql"] = "down: " + err.Error()
		}
		cancel()
	}

	if rdb == nil {
		status["redis"] = "down: not initialized"
	} else {
		rctx, cancel := context.WithTimeout(ctx, healthTimeout)
		if err := rdb.Ping(rctx).Err(); err != nil {
			status["redis"] = "down: " + err.Error()
		}
		cancel()
	}

	clean := cleanBrokers(brokers)
	if len(clean) == 0 {
		status["kafka"] = "down: no brokers configured"
	} else {
		cl, err := kgo.NewClient(kgo.SeedBrokers(clean...))
		if err != nil {
			status["kafka"] = "down: " + err.Error()
		} else {
			kctx, cancel := context.WithTimeout(ctx, healthTimeout)
			adm := kadm.NewClient(cl)
			if _, err := adm.BrokerMetadata(kctx); err != nil {
				status["kafka"] = "down: " + err.Error()
			}
			cancel()
			cl.Close()
		}
	}

	return status
}

func cleanBrokers(brokers []string) []string {
	out := make([]string, 0, len(brokers))
	for _, b := range brokers {
		if trimmed := strings.TrimSpace(b); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}

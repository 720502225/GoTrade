package config

import (
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	AppEnv                   string
	HTTPAddr                 string
	MySQLDSN                 string
	RedisAddr                string
	RedisPassword            string
	KafkaBrokers             []string
	KafkaPaymentTopic        string
	KafkaConsumerGroup       string
	JWTSecret                string
	JWTExpire                time.Duration
	PaymentHMACSecret        string
	OrderExpireDuration      time.Duration
	CacheEnabled             bool
	RateLimitEnabled         bool
	RateLimitUserRPS         int
	RateLimitActivityRPS     int
	RateLimitWindowSec       int
	RateLimitFallbackLocal   int
	WorkerEnabled            bool
	OutboxPollInterval       time.Duration
	OutboxBatchSize          int
	OutboxLeaseDuration      time.Duration
	OutboxMaxAttempts        int
	TimeoutScanInterval      time.Duration
	TimeoutBatchSize         int
	WebhookHTTPTimeout       time.Duration
	WebhookMaxRetries        int
	SyncWebhookForBench      bool
	DefaultMockWebhookURL    string
}

func Load() Config {
	return Config{
		AppEnv:                 envStr("APP_ENV", "dev"),
		HTTPAddr:               envStr("HTTP_ADDR", ":8080"),
		MySQLDSN:               envStr("MYSQL_DSN", "gotrade:gotrade123@tcp(127.0.0.1:3306)/gotrade?parseTime=true&loc=UTC&charset=utf8mb4&timeout=5s&readTimeout=5s&writeTimeout=5s"),
		RedisAddr:              envStr("REDIS_ADDR", "127.0.0.1:16379"),
		RedisPassword:          envStr("REDIS_PASSWORD", ""),
		KafkaBrokers:           strings.Split(envStr("KAFKA_BROKERS", "127.0.0.1:9092"), ","),
		KafkaPaymentTopic:      envStr("KAFKA_PAYMENT_TOPIC", "gotrade.payment.succeeded"),
		KafkaConsumerGroup:     envStr("KAFKA_CONSUMER_GROUP", "gotrade-webhook-consumer"),
		JWTSecret:              envStr("JWT_SECRET", "gotrade-dev-jwt-secret-change-in-prod"),
		JWTExpire:              time.Duration(envInt("JWT_EXPIRE_HOURS", 24)) * time.Hour,
		PaymentHMACSecret:      envStr("PAYMENT_HMAC_SECRET", "gotrade-dev-hmac-secret-change-in-prod"),
		OrderExpireDuration:    time.Duration(envInt("ORDER_EXPIRE_SECONDS", 900)) * time.Second,
		CacheEnabled:           envBool("CACHE_ENABLED", true),
		RateLimitEnabled:       envBool("RATE_LIMIT_ENABLED", true),
		RateLimitUserRPS:       envInt("RATE_LIMIT_USER_LIMIT", 10),
		RateLimitActivityRPS:   envInt("RATE_LIMIT_ACTIVITY_LIMIT", 200),
		RateLimitWindowSec:     envInt("RATE_LIMIT_WINDOW_SECONDS", 1),
		RateLimitFallbackLocal: envInt("RATE_LIMIT_FALLBACK_LOCAL_RPS", 100),
		WorkerEnabled:          envBool("WORKER_ENABLED", true),
		OutboxPollInterval:     time.Duration(envInt("OUTBOX_POLL_MS", 200)) * time.Millisecond,
		OutboxBatchSize:        envInt("OUTBOX_BATCH_SIZE", 50),
		OutboxLeaseDuration:    time.Duration(envInt("OUTBOX_LEASE_SECONDS", 10)) * time.Second,
		OutboxMaxAttempts:      envInt("OUTBOX_MAX_ATTEMPTS", 8),
		TimeoutScanInterval:    time.Duration(envInt("TIMEOUT_SCAN_MS", 1000)) * time.Millisecond,
		TimeoutBatchSize:       envInt("TIMEOUT_BATCH_SIZE", 100),
		WebhookHTTPTimeout:     time.Duration(envInt("WEBHOOK_TIMEOUT_MS", 2000)) * time.Millisecond,
		WebhookMaxRetries:      envInt("WEBHOOK_MAX_RETRIES", 4),
		SyncWebhookForBench:    envBool("SYNC_WEBHOOK_FOR_BENCH", false),
		DefaultMockWebhookURL:  envStr("DEFAULT_MOCK_WEBHOOK_URL", "http://127.0.0.1:8089/webhook/orders"),
	}
}

func envStr(key, def string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func envBool(key string, def bool) bool {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			return b
		}
	}
	return def
}

package mq

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
	"github.com/twmb/franz-go/pkg/kgo"

	"gotrade/internal/config"
	"gotrade/internal/model"
)

const (
	defaultWebhookHTTPTimeout = 2 * time.Second
	defaultWebhookMaxRetries  = 4

	webhookBackoffUnit   = 100 * time.Millisecond
	webhookBackoffCap    = 30 * time.Second
	fetchErrBackoff      = 200 * time.Millisecond
	maxLastErrorRunes    = 500
	maxErrorBodyBytes    = 256
	detachedWriteTimeout = 5 * time.Second
)

var errInvalidPayload = errors.New("invalid payment succeeded payload")

// KafkaPublisher publishes outbox messages synchronously to Kafka and satisfies outbox.Publisher.
type KafkaPublisher struct {
	client *kgo.Client
}

// NewKafkaPublisher wraps an initialized franz-go client for synchronous publishing.
func NewKafkaPublisher(client *kgo.Client) *KafkaPublisher {
	return &KafkaPublisher{client: client}
}

// Publish sends a single keyed message synchronously to Kafka and waits for broker acks.
func (p *KafkaPublisher) Publish(ctx context.Context, topic, key string, value []byte) error {
	if p == nil || p.client == nil {
		return errors.New("kafka publisher client is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	rec := &kgo.Record{
		Topic: topic,
		Key:   []byte(key),
		Value: value,
	}
	return p.client.ProduceSync(ctx, rec).FirstErr()
}

// ComputeWebhookHMAC computes the lowercase hex-encoded HMAC-SHA256 signature of payload with secret.
func ComputeWebhookHMAC(secret string, payload []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	_, _ = mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil))
}

// WebhookRetryBackoff returns the exponential backoff delay for a 1-indexed webhook retry:
// retry 1 -> 100ms, retry 2 -> 300ms, retry 3 -> 700ms, retry 4 -> 1500ms, capped at 30s.
func WebhookRetryBackoff(retry int) time.Duration {
	if retry <= 1 {
		return webhookBackoffUnit
	}
	if retry >= 10 {
		return webhookBackoffCap
	}
	factor := (1 << uint(retry)) - 1
	d := time.Duration(factor) * webhookBackoffUnit
	if d > webhookBackoffCap {
		return webhookBackoffCap
	}
	return d
}

type kafkaConsumerClient interface {
	Close()
	PollFetches(ctx context.Context) kgo.Fetches
	AllowRebalance()
	CommitRecords(ctx context.Context, rs ...*kgo.Record) error
	SetOffsets(setOffsets map[string]map[int32]kgo.EpochOffset)
}

var _ kafkaConsumerClient = (*kgo.Client)(nil)

// WebhookConsumer consumes payment-succeeded Kafka events, deduplicates deliveries via
// merchant_webhook_delivery's unique index, and dispatches signed HTTP webhooks with retries.
type WebhookConsumer struct {
	db              *sqlx.DB
	client          kafkaConsumerClient
	httpClient      *http.Client
	maxRetries      int
	backoffFn       func(int) time.Duration
	fetchErrBackoff time.Duration
	processFn       func(ctx context.Context, raw []byte) error
}

func newWebhookHTTPClient(timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = defaultWebhookHTTPTimeout
	}
	return &http.Client{
		Timeout: timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// NewWebhookConsumer initializes a franz-go consumer group client with manual offset commits
// and rebalance blocking during poll processing.
func NewWebhookConsumer(db *sqlx.DB, cfg config.Config) (*WebhookConsumer, error) {
	brokers := cleanBrokers(cfg.KafkaBrokers)
	if len(brokers) == 0 {
		return nil, errors.New("kafka brokers must not be empty")
	}
	group := strings.TrimSpace(cfg.KafkaConsumerGroup)
	if group == "" {
		return nil, errors.New("kafka consumer group must not be empty")
	}
	topic := strings.TrimSpace(cfg.KafkaPaymentTopic)
	if topic == "" {
		return nil, errors.New("kafka payment topic must not be empty")
	}

	httpTimeout := cfg.WebhookHTTPTimeout
	if httpTimeout <= 0 {
		httpTimeout = defaultWebhookHTTPTimeout
	}
	maxRetries := cfg.WebhookMaxRetries
	if maxRetries <= 0 {
		maxRetries = defaultWebhookMaxRetries
	}

	client, err := kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
	)
	if err != nil {
		return nil, fmt.Errorf("create kafka webhook consumer: %w", err)
	}

	return &WebhookConsumer{
		db:              db,
		client:          client,
		httpClient:      newWebhookHTTPClient(httpTimeout),
		maxRetries:      maxRetries,
		backoffFn:       WebhookRetryBackoff,
		fetchErrBackoff: fetchErrBackoff,
	}, nil
}

// Close shuts down the underlying Kafka consumer client and closes idle HTTP connections cleanly.
func (c *WebhookConsumer) Close() {
	if c == nil {
		return
	}
	if c.client != nil {
		c.client.Close()
	}
	if c.httpClient != nil {
		c.httpClient.CloseIdleConnections()
	}
}

// Run polls Kafka records and commits offsets strictly after ProcessMessage succeeds
// (or records a permanent dead-letter outcome).
func (c *WebhookConsumer) Run(ctx context.Context) {
	if c == nil || c.client == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}

	for {
		if ctx.Err() != nil {
			return
		}
		if !c.pollOnce(ctx) {
			return
		}
	}
}

func (c *WebhookConsumer) errBackoff() time.Duration {
	if c != nil && c.fetchErrBackoff > 0 {
		return c.fetchErrBackoff
	}
	return fetchErrBackoff
}

func (c *WebhookConsumer) pollOnce(ctx context.Context) bool {
	fetches := c.client.PollFetches(ctx)
	rebalanceAllowed := false
	allowRebalance := func() {
		if !rebalanceAllowed {
			rebalanceAllowed = true
			c.client.AllowRebalance()
		}
	}
	defer allowRebalance()

	if fetches.IsClientClosed() {
		return false
	}

	if errs := fetches.Errors(); len(errs) > 0 {
		for _, fe := range errs {
			if ctx.Err() != nil || errors.Is(fe.Err, context.Canceled) || errors.Is(fe.Err, context.DeadlineExceeded) {
				return false
			}
			log.Printf("kafka webhook consumer fetch error (topic=%s partition=%d): %v",
				fe.Topic, fe.Partition, fe.Err)
		}
		if fetches.NumRecords() == 0 {
			allowRebalance()
			return sleepWithContext(ctx, c.errBackoff())
		}
	}

	processFn := c.processFn
	if processFn == nil {
		processFn = c.ProcessMessage
	}

	stopped := false
	var rewindOffsets map[string]map[int32]kgo.EpochOffset
	markRewind := func(rec *kgo.Record) {
		if rewindOffsets == nil {
			rewindOffsets = make(map[string]map[int32]kgo.EpochOffset)
		}
		parts := rewindOffsets[rec.Topic]
		if parts == nil {
			parts = make(map[int32]kgo.EpochOffset)
			rewindOffsets[rec.Topic] = parts
		}
		parts[rec.Partition] = kgo.EpochOffset{
			Epoch:  rec.LeaderEpoch,
			Offset: rec.Offset,
		}
	}

	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if stopped || p.Err != nil {
			return
		}
		for _, rec := range p.Records {
			if err := processFn(ctx, rec.Value); err != nil {
				if errors.Is(err, errInvalidPayload) {
					log.Printf("webhook consumer skipping malformed record (topic=%s partition=%d offset=%d): %v",
						rec.Topic, rec.Partition, rec.Offset, err)
					if commitErr := c.client.CommitRecords(ctx, rec); commitErr != nil {
						if ctx.Err() != nil {
							stopped = true
							return
						}
						log.Printf("webhook consumer commit malformed offset error (topic=%s partition=%d offset=%d): %v",
							rec.Topic, rec.Partition, rec.Offset, commitErr)
						markRewind(rec)
						return
					}
					continue
				}
				if ctx.Err() != nil {
					stopped = true
					return
				}
				log.Printf("webhook consumer process message error (topic=%s partition=%d offset=%d): %v",
					rec.Topic, rec.Partition, rec.Offset, err)
				// Rewind fetch cursor to rec.Offset and stop processing this partition
				// so uncommitted records are re-fetched instead of silently skipped.
				markRewind(rec)
				return
			}

			if err := c.client.CommitRecords(ctx, rec); err != nil {
				if ctx.Err() != nil {
					stopped = true
					return
				}
				log.Printf("webhook consumer commit offset error (topic=%s partition=%d offset=%d): %v",
					rec.Topic, rec.Partition, rec.Offset, err)
				markRewind(rec)
				return
			}
		}
	})

	if len(rewindOffsets) > 0 {
		// Must call SetOffsets before AllowRebalance while BlockRebalanceOnPoll is held.
		c.client.SetOffsets(rewindOffsets)
	}
	allowRebalance()

	if stopped {
		return false
	}
	if len(rewindOffsets) > 0 {
		return sleepWithContext(ctx, c.errBackoff())
	}
	return true
}

// ProcessMessage deserializes a PaymentSucceededPayload, enforces idempotent delivery per
// (event_id, merchant_id) via uk_delivery_event_merchant, and delivers the signed HTTP POST
// outside any DB transaction with exponential backoff retries before dead-lettering.
func (c *WebhookConsumer) ProcessMessage(ctx context.Context, raw []byte) error {
	if c == nil || c.db == nil {
		return errors.New("webhook consumer db is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	if !utf8.Valid(raw) {
		return fmt.Errorf("%w: payload is not valid UTF-8", errInvalidPayload)
	}

	var payload model.PaymentSucceededPayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return fmt.Errorf("%w: %v", errInvalidPayload, err)
	}
	payload.EventID = strings.TrimSpace(payload.EventID)
	if payload.EventID == "" || len(payload.EventID) > 36 || payload.MerchantID == 0 || payload.OrderID == 0 {
		return fmt.Errorf("%w: valid eventId (<=36 chars), merchantId, and orderId are required", errInvalidPayload)
	}

	var m struct {
		WebhookURL    string `db:"webhook_url"`
		WebhookSecret string `db:"webhook_secret"`
	}
	const selectMerchantQ = `SELECT webhook_url, webhook_secret FROM merchant WHERE id = ?`
	if err := c.db.GetContext(ctx, &m, selectMerchantQ, payload.MerchantID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			log.Printf("webhook consumer merchant %d not found for event %s, skipping",
				payload.MerchantID, payload.EventID)
			return nil
		}
		return fmt.Errorf("query merchant %d: %w", payload.MerchantID, err)
	}

	targetURL := strings.TrimSpace(m.WebhookURL)
	if targetURL == "" {
		return nil
	}

	// Step 3: Idempotent delivery claim via uk_delivery_event_merchant(event_id, merchant_id).
	existingAttempts := 0
	const insertDeliveryQ = `
		INSERT INTO merchant_webhook_delivery
			(event_id, merchant_id, order_id, target_url, payload, status, attempts)
		VALUES (?, ?, ?, ?, ?, ?, 0)`
	_, err := c.db.ExecContext(
		ctx,
		insertDeliveryQ,
		payload.EventID,
		payload.MerchantID,
		payload.OrderID,
		targetURL,
		string(raw),
		model.DeliveryStatusPending,
	)
	if err != nil {
		if !isDuplicateKeyErr(err) {
			return fmt.Errorf("insert webhook delivery claim: %w", err)
		}

		var existing model.WebhookDelivery
		const selectExistingQ = `
			SELECT id, event_id, merchant_id, order_id, target_url, payload, status, attempts,
			       last_http_status, last_error, delivered_at, created_at, updated_at
			FROM merchant_webhook_delivery
			WHERE event_id = ? AND merchant_id = ?`
		if err := c.db.GetContext(ctx, &existing, selectExistingQ, payload.EventID, payload.MerchantID); err != nil {
			return fmt.Errorf("load existing webhook delivery: %w", err)
		}
		if existing.Status == model.DeliveryStatusSucceeded || existing.Status == model.DeliveryStatusDead {
			return nil
		}
		existingAttempts = existing.Attempts
	}

	// Step 4: Deliver signed HTTP POST outside any DB transaction with exponential backoff retries.
	maxRetries := c.maxRetries
	if maxRetries <= 0 {
		maxRetries = defaultWebhookMaxRetries
	}
	maxAttempts := maxRetries + 1
	attempts := existingAttempts

	if attempts >= maxAttempts {
		updateCtx, cancel := statusUpdateContext(ctx)
		const markDeadExhaustedQ = `
			UPDATE merchant_webhook_delivery
			SET status = ?, last_error = COALESCE(NULLIF(last_error, ''), ?)
			WHERE event_id = ? AND merchant_id = ? AND status NOT IN (?, ?)`
		_, err := c.db.ExecContext(
			updateCtx,
			markDeadExhaustedQ,
			model.DeliveryStatusDead,
			"max webhook delivery attempts reached",
			payload.EventID,
			payload.MerchantID,
			model.DeliveryStatusSucceeded,
			model.DeliveryStatusDead,
		)
		cancel()
		if err != nil {
			return fmt.Errorf("mark webhook delivery dead: %w", err)
		}
		log.Printf("webhook delivery dead-lettered immediately (event=%s merchant=%d attempts=%d maxAttempts=%d)",
			payload.EventID, payload.MerchantID, attempts, maxAttempts)
		return nil
	}

	backoffFn := c.backoffFn
	if backoffFn == nil {
		backoffFn = WebhookRetryBackoff
	}

	for {
		attempts++
		statusCode, postErr := c.postWebhook(ctx, targetURL, m.WebhookSecret, payload.EventID, raw)
		if postErr == nil {
			updateCtx, cancel := statusUpdateContext(ctx)
			const markSucceededQ = `
				UPDATE merchant_webhook_delivery
				SET status = ?, attempts = ?, last_http_status = ?, last_error = NULL, delivered_at = ?
				WHERE event_id = ? AND merchant_id = ?`
			_, err := c.db.ExecContext(
				updateCtx,
				markSucceededQ,
				model.DeliveryStatusSucceeded,
				attempts,
				statusCode,
				time.Now().UTC().Truncate(time.Millisecond),
				payload.EventID,
				payload.MerchantID,
			)
			cancel()
			if err != nil {
				return fmt.Errorf("mark webhook delivery succeeded: %w", err)
			}
			return nil
		}

		// On graceful shutdown cancellation, do not advance retries to DEAD and do not commit offset.
		if ctx.Err() != nil {
			return ctx.Err()
		}

		var lastHTTPStatus sql.NullInt64
		if statusCode > 0 {
			lastHTTPStatus = sql.NullInt64{Int64: int64(statusCode), Valid: true}
		}
		errMsg := truncateError(postErr.Error(), maxLastErrorRunes)

		if attempts >= maxAttempts {
			updateCtx, cancel := statusUpdateContext(ctx)
			const markDeadQ = `
				UPDATE merchant_webhook_delivery
				SET status = ?, attempts = ?, last_http_status = ?, last_error = ?
				WHERE event_id = ? AND merchant_id = ?`
			_, err := c.db.ExecContext(
				updateCtx,
				markDeadQ,
				model.DeliveryStatusDead,
				attempts,
				lastHTTPStatus,
				errMsg,
				payload.EventID,
				payload.MerchantID,
			)
			cancel()
			if err != nil {
				return fmt.Errorf("mark webhook delivery dead: %w", err)
			}
			log.Printf("webhook delivery dead-lettered (event=%s merchant=%d attempts=%d): %v",
				payload.EventID, payload.MerchantID, attempts, postErr)
			return nil
		}

		const markRetryingQ = `
			UPDATE merchant_webhook_delivery
			SET status = ?, attempts = ?, last_http_status = ?, last_error = ?
			WHERE event_id = ? AND merchant_id = ?`
		if _, err := c.db.ExecContext(
			ctx,
			markRetryingQ,
			model.DeliveryStatusRetrying,
			attempts,
			lastHTTPStatus,
			errMsg,
			payload.EventID,
			payload.MerchantID,
		); err != nil {
			return fmt.Errorf("mark webhook delivery retrying: %w", err)
		}

		if !sleepWithContext(ctx, backoffFn(attempts)) {
			return ctx.Err()
		}
	}
}

func (c *WebhookConsumer) postWebhook(ctx context.Context, targetURL, secret, eventID string, raw []byte) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(raw))
	if err != nil {
		return 0, fmt.Errorf("build webhook request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-GoTrade-Event-ID", eventID)
	req.Header.Set("X-GoTrade-Signature", ComputeWebhookHMAC(secret, raw))

	client := c.httpClient
	if client == nil {
		client = newWebhookHTTPClient(defaultWebhookHTTPTimeout)
	}

	resp, err := client.Do(req)
	if err != nil {
		return 0, fmt.Errorf("send webhook request: %w", err)
	}
	defer resp.Body.Close()

	bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return resp.StatusCode, nil
	}

	snippet := strings.TrimSpace(string(bodyBytes))
	if snippet != "" {
		return resp.StatusCode, fmt.Errorf("webhook returned HTTP %d: %s", resp.StatusCode, snippet)
	}
	return resp.StatusCode, fmt.Errorf("webhook returned HTTP %d", resp.StatusCode)
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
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

func isDuplicateKeyErr(err error) bool {
	var mysqlErr *mysql.MySQLError
	return errors.As(err, &mysqlErr) && mysqlErr.Number == 1062
}

func truncateError(s string, maxRunes int) string {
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

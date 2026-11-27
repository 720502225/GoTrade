package mq

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
	"github.com/twmb/franz-go/pkg/kgo"

	"gotrade/internal/config"
	"gotrade/internal/model"
)

func TestKafkaPublisherNilGuards(t *testing.T) {
	var nilPub *KafkaPublisher
	if err := nilPub.Publish(context.Background(), "topic", "1", []byte("{}")); err == nil {
		t.Fatal("expected error from nil KafkaPublisher")
	}

	emptyPub := NewKafkaPublisher(nil)
	if err := emptyPub.Publish(context.Background(), "topic", "1", []byte("{}")); err == nil {
		t.Fatal("expected error from KafkaPublisher with nil client")
	}
}

func TestNewWebhookConsumerValidation(t *testing.T) {
	if _, err := NewWebhookConsumer(nil, config.Config{}); err == nil {
		t.Fatal("expected error when kafka brokers are empty")
	}
	if _, err := NewWebhookConsumer(nil, config.Config{
		KafkaBrokers: []string{"127.0.0.1:9092"},
	}); err == nil {
		t.Fatal("expected error when consumer group is empty")
	}
	if _, err := NewWebhookConsumer(nil, config.Config{
		KafkaBrokers:       []string{"127.0.0.1:9092"},
		KafkaConsumerGroup: "gotrade-webhook-consumer",
	}); err == nil {
		t.Fatal("expected error when kafka topic is empty")
	}
}

func TestPostWebhookHeadersSignatureAndStatuses(t *testing.T) {
	const (
		secret  = "test-webhook-secret"
		eventID = "evt-12345"
	)
	raw := []byte(`{"eventId":"evt-12345","orderId":99,"merchantId":7,"totalAmountFen":5000}`)

	var gotContentType, gotEventID, gotSig string
	var gotBody []byte

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotContentType = r.Header.Get("Content-Type")
		gotEventID = r.Header.Get("X-GoTrade-Event-ID")
		gotSig = r.Header.Get("X-GoTrade-Signature")
		gotBody, _ = io.ReadAll(r.Body)

		if r.URL.Path == "/fail" {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("downstream unavailable"))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"received":true}`))
	}))
	defer srv.Close()

	consumer := &WebhookConsumer{
		httpClient: &http.Client{Timeout: 2 * time.Second},
	}

	code, err := consumer.postWebhook(context.Background(), srv.URL+"/ok", secret, eventID, raw)
	if err != nil {
		t.Fatalf("expected 200 OK webhook post to succeed, got err=%v", err)
	}
	if code != http.StatusOK {
		t.Fatalf("statusCode = %d, want 200", code)
	}
	if gotContentType != "application/json" {
		t.Fatalf("Content-Type = %q, want application/json", gotContentType)
	}
	if gotEventID != eventID {
		t.Fatalf("X-GoTrade-Event-ID = %q, want %q", gotEventID, eventID)
	}
	if wantSig := ComputeWebhookHMAC(secret, raw); gotSig != wantSig {
		t.Fatalf("X-GoTrade-Signature = %q, want %q", gotSig, wantSig)
	}
	if string(gotBody) != string(raw) {
		t.Fatalf("body = %q, want %q", string(gotBody), string(raw))
	}

	code, err = consumer.postWebhook(context.Background(), srv.URL+"/fail", secret, eventID, raw)
	if err == nil {
		t.Fatal("expected error for 503 response")
	}
	if code != http.StatusServiceUnavailable {
		t.Fatalf("statusCode = %d, want 503", code)
	}
}

func TestSleepWithContext(t *testing.T) {
	if !sleepWithContext(context.Background(), 5*time.Millisecond) {
		t.Fatal("expected sleepWithContext to complete normally")
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if sleepWithContext(ctx, time.Minute) {
		t.Fatal("expected sleepWithContext to abort immediately on canceled context")
	}
}

func TestProcessMessageNilDBGuard(t *testing.T) {
	consumer := &WebhookConsumer{}
	if err := consumer.ProcessMessage(context.Background(), []byte(`{}`)); err == nil {
		t.Fatal("expected error when db is nil")
	}
	if errors.Is(errInvalidPayload, nil) {
		t.Fatal("sentinel errInvalidPayload should be non-nil")
	}
}

type fakeKafkaClient struct {
	mu           sync.Mutex
	fetches      kgo.Fetches
	commitErrAt  map[int64]error
	committed    []int64
	rewinds      []map[string]map[int32]kgo.EpochOffset
	callOrder    []string
	closed       bool
}

func (f *fakeKafkaClient) Close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	f.callOrder = append(f.callOrder, "Close")
}

func (f *fakeKafkaClient) PollFetches(_ context.Context) kgo.Fetches {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.callOrder = append(f.callOrder, "PollFetches")
	return f.fetches
}

func (f *fakeKafkaClient) AllowRebalance() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.callOrder = append(f.callOrder, "AllowRebalance")
}

func (f *fakeKafkaClient) CommitRecords(_ context.Context, rs ...*kgo.Record) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, r := range rs {
		if f.commitErrAt != nil {
			if err, ok := f.commitErrAt[r.Offset]; ok {
				f.callOrder = append(f.callOrder, fmt.Sprintf("CommitErr:%d", r.Offset))
				return err
			}
		}
		f.committed = append(f.committed, r.Offset)
		f.callOrder = append(f.callOrder, fmt.Sprintf("Commit:%d", r.Offset))
	}
	return nil
}

func (f *fakeKafkaClient) SetOffsets(setOffsets map[string]map[int32]kgo.EpochOffset) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := make(map[string]map[int32]kgo.EpochOffset, len(setOffsets))
	for topic, parts := range setOffsets {
		cp[topic] = make(map[int32]kgo.EpochOffset, len(parts))
		for p, eo := range parts {
			cp[topic][p] = eo
		}
	}
	f.rewinds = append(f.rewinds, cp)
	f.callOrder = append(f.callOrder, "SetOffsets")
}

func makeTestFetches(topic string, partition int32, leaderEpoch int32, offsets ...int64) kgo.Fetches {
	recs := make([]*kgo.Record, len(offsets))
	for i, off := range offsets {
		recs[i] = &kgo.Record{
			Topic:       topic,
			Partition:   partition,
			Offset:      off,
			LeaderEpoch: leaderEpoch,
			Value:       []byte(fmt.Sprintf("payload-%d", off)),
		}
	}
	return kgo.Fetches{{
		Topics: []kgo.FetchTopic{{
			Topic: topic,
			Partitions: []kgo.FetchPartition{{
				Partition: partition,
				Records:   recs,
			}},
		}},
	}}
}

func TestPollOnceRewindsOnTransientProcessError(t *testing.T) {
	fc := &fakeKafkaClient{
		fetches: makeTestFetches("payments", 2, 7, 10, 11, 12),
	}
	var processed []string
	c := &WebhookConsumer{
		client:          fc,
		fetchErrBackoff: 5 * time.Millisecond,
		processFn: func(_ context.Context, raw []byte) error {
			processed = append(processed, string(raw))
			if string(raw) == "payload-11" {
				return errors.New("temporary db outage")
			}
			return nil
		},
	}

	start := time.Now()
	if !c.pollOnce(context.Background()) {
		t.Fatal("expected pollOnce to return true on transient error")
	}
	if elapsed := time.Since(start); elapsed < 4*time.Millisecond {
		t.Fatalf("expected brief backoff sleep on rewind, elapsed=%v", elapsed)
	}

	if len(processed) != 2 || processed[0] != "payload-10" || processed[1] != "payload-11" {
		t.Fatalf("expected offsets 10 and 11 processed (12 untouched), got %v", processed)
	}
	if len(fc.committed) != 1 || fc.committed[0] != 10 {
		t.Fatalf("expected only offset 10 committed, got %v", fc.committed)
	}
	if len(fc.rewinds) != 1 {
		t.Fatalf("expected 1 SetOffsets call, got %d", len(fc.rewinds))
	}
	gotEO := fc.rewinds[0]["payments"][2]
	if gotEO != (kgo.EpochOffset{Epoch: 7, Offset: 11}) {
		t.Fatalf("rewind EpochOffset = %+v, want {Epoch:7 Offset:11}", gotEO)
	}

	setIdx, allowIdx := -1, -1
	for i, op := range fc.callOrder {
		if op == "SetOffsets" {
			setIdx = i
		}
		if op == "AllowRebalance" {
			allowIdx = i
		}
	}
	if setIdx < 0 || allowIdx < 0 || setIdx >= allowIdx {
		t.Fatalf("SetOffsets must run before AllowRebalance, callOrder=%v", fc.callOrder)
	}
}

func TestPollOnceRewindsOnCommitError(t *testing.T) {
	fc := &fakeKafkaClient{
		fetches:     makeTestFetches("payments", 1, 4, 20, 21, 22),
		commitErrAt: map[int64]error{21: errors.New("coordinator not available")},
	}
	var processed []string
	c := &WebhookConsumer{
		client:          fc,
		fetchErrBackoff: 1 * time.Millisecond,
		processFn: func(_ context.Context, raw []byte) error {
			processed = append(processed, string(raw))
			return nil
		},
	}

	if !c.pollOnce(context.Background()) {
		t.Fatal("expected pollOnce to return true on commit error")
	}
	if len(processed) != 2 || processed[0] != "payload-20" || processed[1] != "payload-21" {
		t.Fatalf("expected only offsets 20 and 21 processed, got %v", processed)
	}
	if len(fc.committed) != 1 || fc.committed[0] != 20 {
		t.Fatalf("expected only offset 20 committed, got %v", fc.committed)
	}
	if len(fc.rewinds) != 1 {
		t.Fatalf("expected 1 SetOffsets call, got %d", len(fc.rewinds))
	}
	if got := fc.rewinds[0]["payments"][1]; got != (kgo.EpochOffset{Epoch: 4, Offset: 21}) {
		t.Fatalf("rewind EpochOffset = %+v, want {Epoch:4 Offset:21}", got)
	}
}

func TestPollOnceSkipsInvalidPayloadAndRewindsIfCommitFails(t *testing.T) {
	fc := &fakeKafkaClient{
		fetches: makeTestFetches("payments", 0, 2, 30, 31),
	}
	c := &WebhookConsumer{
		client:          fc,
		fetchErrBackoff: 1 * time.Millisecond,
		processFn: func(_ context.Context, raw []byte) error {
			if string(raw) == "payload-30" {
				return fmt.Errorf("%w: bad json", errInvalidPayload)
			}
			return nil
		},
	}

	if !c.pollOnce(context.Background()) {
		t.Fatal("expected pollOnce to return true")
	}
	if len(fc.committed) != 2 || fc.committed[0] != 30 || fc.committed[1] != 31 {
		t.Fatalf("expected offsets 30 and 31 committed, got %v", fc.committed)
	}
	if len(fc.rewinds) != 0 {
		t.Fatalf("expected no rewinds on valid skip, got %v", fc.rewinds)
	}

	fcErr := &fakeKafkaClient{
		fetches:     makeTestFetches("payments", 0, 2, 40, 41),
		commitErrAt: map[int64]error{40: errors.New("commit failed")},
	}
	cErr := &WebhookConsumer{
		client:          fcErr,
		fetchErrBackoff: 1 * time.Millisecond,
		processFn: func(_ context.Context, _ []byte) error {
			return fmt.Errorf("%w: bad json", errInvalidPayload)
		},
	}
	if !cErr.pollOnce(context.Background()) {
		t.Fatal("expected pollOnce to return true when malformed commit fails")
	}
	if len(fcErr.rewinds) != 1 || fcErr.rewinds[0]["payments"][0] != (kgo.EpochOffset{Epoch: 2, Offset: 40}) {
		t.Fatalf("expected rewind to offset 40 on malformed commit failure, got %v", fcErr.rewinds)
	}
}

func TestPostWebhookDoesNotFollowRedirectsAndCloseIdle(t *testing.T) {
	var targetHits atomic.Int32
	targetSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		targetHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer targetSrv.Close()

	redirSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, targetSrv.URL, http.StatusFound)
	}))
	defer redirSrv.Close()

	raw := []byte(`{"eventId":"evt-redir","orderId":10,"merchantId":2,"totalAmountFen":100}`)

	// Test both configured client and nil-client fallback.
	for name, consumer := range map[string]*WebhookConsumer{
		"configured": {httpClient: newWebhookHTTPClient(time.Second)},
		"fallback":   {},
	} {
		t.Run(name, func(t *testing.T) {
			code, err := consumer.postWebhook(context.Background(), redirSrv.URL, "sec", "evt-redir", raw)
			if err == nil {
				t.Fatalf("expected 302 redirect to be treated as failure")
			}
			if code != http.StatusFound {
				t.Fatalf("statusCode = %d, want 302", code)
			}
			if targetHits.Load() != 0 {
				t.Fatalf("SSRF redirect followed: targetHits = %d, want 0", targetHits.Load())
			}
			consumer.Close()
		})
	}

	// Verify NewWebhookConsumer sets CheckRedirect and Close safely shuts down client + idle conns.
	wc, err := NewWebhookConsumer(nil, config.Config{
		KafkaBrokers:       []string{"127.0.0.1:19092"},
		KafkaConsumerGroup: "test-grp",
		KafkaPaymentTopic:  "test-topic",
	})
	if err != nil {
		t.Fatalf("NewWebhookConsumer: %v", err)
	}
	defer wc.Close()
	if wc.httpClient == nil || wc.httpClient.CheckRedirect == nil {
		t.Fatal("expected NewWebhookConsumer to configure httpClient.CheckRedirect")
	}
	if err := wc.httpClient.CheckRedirect(nil, nil); !errors.Is(err, http.ErrUseLastResponse) {
		t.Fatalf("CheckRedirect returned %v, want http.ErrUseLastResponse", err)
	}
}

type mqStubState struct {
	mu              sync.Mutex
	merchantURL     string
	merchantSecret  string
	existingStatus  string
	existingAttempt int
	queries         []string
	deadUpdates     int
	failOnAnyQuery  bool
}

type mqStubConnector struct{ state *mqStubState }

func (c *mqStubConnector) Connect(context.Context) (driver.Conn, error) {
	return &mqStubConn{state: c.state}, nil
}
func (c *mqStubConnector) Driver() driver.Driver { return nil }

type mqStubConn struct{ state *mqStubState }

func (c *mqStubConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("unsupported") }
func (c *mqStubConn) Close() error                        { return nil }
func (c *mqStubConn) Begin() (driver.Tx, error)           { return nil, errors.New("unsupported") }

func (c *mqStubConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.state.queries = append(c.state.queries, query)
	if c.state.failOnAnyQuery {
		return nil, errors.New("unexpected db query")
	}
	if strings.Contains(query, "FROM merchant ") {
		return &mqSingleRow{
			cols: []string{"webhook_url", "webhook_secret"},
			vals: []driver.Value{c.state.merchantURL, c.state.merchantSecret},
		}, nil
	}
	if strings.Contains(query, "FROM merchant_webhook_delivery") {
		now := time.Now().UTC()
		return &mqSingleRow{
			cols: []string{
				"id", "event_id", "merchant_id", "order_id", "target_url", "payload",
				"status", "attempts", "last_http_status", "last_error", "delivered_at", "created_at", "updated_at",
			},
			vals: []driver.Value{
				int64(1), "evt-exhausted", int64(7), int64(99), c.state.merchantURL, "{}",
				c.state.existingStatus, int64(c.state.existingAttempt), int64(503), "prev err", nil, now, now,
			},
		}, nil
	}
	return nil, fmt.Errorf("unexpected query: %s", query)
}

func (c *mqStubConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.state.mu.Lock()
	defer c.state.mu.Unlock()
	c.state.queries = append(c.state.queries, query)
	if c.state.failOnAnyQuery {
		return nil, errors.New("unexpected db exec")
	}
	if strings.Contains(query, "INSERT INTO merchant_webhook_delivery") {
		return nil, &mysql.MySQLError{Number: 1062, Message: "Duplicate entry"}
	}
	if strings.Contains(query, "UPDATE merchant_webhook_delivery") {
		if len(args) > 0 && args[0].Value == model.DeliveryStatusDead {
			c.state.deadUpdates++
		}
		return driver.RowsAffected(1), nil
	}
	return nil, fmt.Errorf("unexpected exec: %s", query)
}

type mqSingleRow struct {
	cols []string
	vals []driver.Value
	done bool
}

func (r *mqSingleRow) Columns() []string { return r.cols }
func (r *mqSingleRow) Close() error      { return nil }
func (r *mqSingleRow) Next(dest []driver.Value) error {
	if r.done {
		return io.EOF
	}
	r.done = true
	copy(dest, r.vals)
	return nil
}

func TestProcessMessagePoisonPillValidation(t *testing.T) {
	state := &mqStubState{failOnAnyQuery: true}
	db := sqlx.NewDb(sql.OpenDB(&mqStubConnector{state: state}), "mysql")
	defer db.Close()

	consumer := &WebhookConsumer{db: db}

	cases := []struct {
		name string
		raw  []byte
	}{
		{name: "invalid utf-8", raw: []byte("{\"eventId\":\"evt-\xff\",\"orderId\":1,\"merchantId\":1}")},
		{name: "eventId over 36 bytes", raw: []byte(`{"eventId":"` + strings.Repeat("a", 37) + `","orderId":1,"merchantId":1}`)},
		{name: "zero orderId", raw: []byte(`{"eventId":"evt-1","orderId":0,"merchantId":1}`)},
		{name: "zero merchantId", raw: []byte(`{"eventId":"evt-1","orderId":1,"merchantId":0}`)},
		{name: "empty eventId", raw: []byte(`{"eventId":"   ","orderId":1,"merchantId":1}`)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := consumer.ProcessMessage(context.Background(), tc.raw)
			if !errors.Is(err, errInvalidPayload) {
				t.Fatalf("ProcessMessage(%s) err = %v, want errInvalidPayload", tc.name, err)
			}
		})
	}
	if len(state.queries) != 0 {
		t.Fatalf("invalid payloads must not hit DB, got queries=%v", state.queries)
	}
}

func TestProcessMessageDeadLettersImmediatelyWhenAttemptsExhausted(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	state := &mqStubState{
		merchantURL:     srv.URL,
		merchantSecret:  "secret",
		existingStatus:  model.DeliveryStatusRetrying,
		existingAttempt: 3, // maxRetries=2 => maxAttempts=3, already exhausted!
	}
	db := sqlx.NewDb(sql.OpenDB(&mqStubConnector{state: state}), "mysql")
	defer db.Close()

	consumer := &WebhookConsumer{
		db:         db,
		httpClient: newWebhookHTTPClient(time.Second),
		maxRetries: 2,
	}

	raw := []byte(`{"eventId":"evt-exhausted","orderId":99,"merchantId":7,"totalAmountFen":100}`)
	if err := consumer.ProcessMessage(context.Background(), raw); err != nil {
		t.Fatalf("expected nil error on immediate dead-letter, got %v", err)
	}
	if hits.Load() != 0 {
		t.Fatalf("expected 0 HTTP webhook requests when attempts already >= maxAttempts, got %d", hits.Load())
	}
	if state.deadUpdates != 1 {
		t.Fatalf("expected 1 DEAD update in DB, got %d", state.deadUpdates)
	}
}

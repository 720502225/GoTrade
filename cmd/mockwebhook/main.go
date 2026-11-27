package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	defaultAddr     = ":8089"
	maxBodyBytes    = 2 << 20 // 2 MiB
	shutdownTimeout = 5 * time.Second
)

// FaultConfig holds runtime fault injection and verification knobs.
type FaultConfig struct {
	DelayMs           int     `json:"delayMs"`
	FailRate          float64 `json:"failRate"`
	FailNextN         int     `json:"failNextN"`
	Down              bool    `json:"down"`
	RequireHMACSecret string  `json:"requireHmacSecret"`
}

// FaultUpdateRequest supports partial updates to FaultConfig and optional stats reset.
type FaultUpdateRequest struct {
	DelayMs           *int     `json:"delayMs"`
	FailRate          *float64 `json:"failRate"`
	FailNextN         *int     `json:"failNextN"`
	Down              *bool    `json:"down"`
	RequireHMACSecret *string  `json:"requireHmacSecret"`
	ResetStats        *bool    `json:"resetStats"`
}

// WebhookStats tracks request outcomes and per-event accepted delivery counts.
type WebhookStats struct {
	TotalRequests  int64          `json:"totalRequests"`
	AcceptedCount  int64          `json:"acceptedCount"`
	FailedCount    int64          `json:"failedCount"`
	DeliveryCounts map[string]int `json:"deliveryCounts"`
}

// StatsSnapshot is the JSON response returned by GET /admin/stats and POST /admin/fault.
type StatsSnapshot struct {
	TotalRequests    int64          `json:"totalRequests"`
	AcceptedCount    int64          `json:"acceptedCount"`
	FailedCount      int64          `json:"failedCount"`
	UniqueEventCount int            `json:"uniqueEventCount"`
	DeliveryCounts   map[string]int `json:"deliveryCounts"`
	Fault            FaultConfig    `json:"fault"`
}

type webhookEventEnvelope struct {
	EventID      string `json:"eventId"`
	EventIDSnake string `json:"event_id"`
}

type mockWebhookServer struct {
	mu    sync.Mutex
	fault FaultConfig
	stats WebhookStats
}

func newMockWebhookServer() *mockWebhookServer {
	return &mockWebhookServer{
		stats: WebhookStats{
			DeliveryCounts: make(map[string]int),
		},
	}
}

func (s *mockWebhookServer) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /webhook/orders", s.handleWebhookOrders)
	mux.HandleFunc("POST /admin/fault", s.handleAdminFault)
	mux.HandleFunc("GET /admin/stats", s.handleAdminStats)
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	return withDevCORS(mux)
}

func withDevCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		origin := strings.TrimSpace(r.Header.Get("Origin"))
		if isAllowedDevOrigin(origin) {
			w.Header().Set("Access-Control-Allow-Origin", "*")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Content-Type")
		}
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func isAllowedDevOrigin(origin string) bool {
	if origin == "" || origin == "*" {
		return true
	}
	return origin == "http://127.0.0.1" || strings.HasPrefix(origin, "http://127.0.0.1:") ||
		origin == "http://localhost" || strings.HasPrefix(origin, "http://localhost:")
}

func (s *mockWebhookServer) handleWebhookOrders(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()

	body, err := io.ReadAll(io.LimitReader(r.Body, maxBodyBytes+1))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"received": false,
			"error":    "failed to read request body",
		})
		return
	}
	if len(body) > maxBodyBytes {
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{
			"received": false,
			"error":    "request body too large",
		})
		return
	}

	eventID := extractEventID(body, r.Header)

	// Fast fail if server is marked down, before applying artificial delay.
	s.mu.Lock()
	if s.fault.Down {
		s.stats.TotalRequests++
		s.stats.FailedCount++
		s.mu.Unlock()
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"received": false,
			"eventId":  eventID,
			"error":    "mock webhook server is down",
		})
		return
	}
	delayMs := s.fault.DelayMs
	s.mu.Unlock()

	if delayMs > 0 {
		timer := time.NewTimer(time.Duration(delayMs) * time.Millisecond)
		select {
		case <-timer.C:
		case <-r.Context().Done():
			timer.Stop()
			s.mu.Lock()
			s.stats.TotalRequests++
			s.stats.FailedCount++
			s.mu.Unlock()
			return
		}
	}

	s.mu.Lock()
	s.stats.TotalRequests++

	if s.fault.Down {
		s.stats.FailedCount++
		s.mu.Unlock()
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"received": false,
			"eventId":  eventID,
			"error":    "mock webhook server is down",
		})
		return
	}

	if s.fault.FailNextN > 0 {
		s.fault.FailNextN--
		s.stats.FailedCount++
		s.mu.Unlock()
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"received": false,
			"eventId":  eventID,
			"error":    "injected failure (failNextN)",
		})
		return
	}

	if s.fault.FailRate > 0 && rand.Float64() < s.fault.FailRate {
		s.stats.FailedCount++
		s.mu.Unlock()
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"received": false,
			"eventId":  eventID,
			"error":    "injected failure (failRate)",
		})
		return
	}

	if s.fault.RequireHMACSecret != "" && !verifyHMAC(s.fault.RequireHMACSecret, body, r.Header.Get("X-GoTrade-Signature")) {
		s.stats.FailedCount++
		s.mu.Unlock()
		writeJSON(w, http.StatusUnauthorized, map[string]any{
			"received": false,
			"eventId":  eventID,
			"error":    "invalid X-GoTrade-Signature",
		})
		return
	}

	s.stats.AcceptedCount++
	if eventID != "" {
		s.stats.DeliveryCounts[eventID]++
	}
	s.mu.Unlock()

	writeJSON(w, http.StatusOK, map[string]any{
		"received": true,
		"eventId":  eventID,
	})
}

func (s *mockWebhookServer) handleAdminFault(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()

	var req FaultUpdateRequest
	dec := json.NewDecoder(io.LimitReader(r.Body, maxBodyBytes))
	if err := dec.Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"error": "invalid json payload: " + err.Error(),
		})
		return
	}

	if req.DelayMs != nil && *req.DelayMs < 0 {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"error": "delayMs must be >= 0",
		})
		return
	}
	if req.FailRate != nil && (*req.FailRate < 0 || *req.FailRate > 1) {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"error": "failRate must be between 0 and 1",
		})
		return
	}
	if req.FailNextN != nil && *req.FailNextN < 0 {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"error": "failNextN must be >= 0",
		})
		return
	}

	s.mu.Lock()
	if req.DelayMs != nil {
		s.fault.DelayMs = *req.DelayMs
	}
	if req.FailRate != nil {
		s.fault.FailRate = *req.FailRate
	}
	if req.FailNextN != nil {
		s.fault.FailNextN = *req.FailNextN
	}
	if req.Down != nil {
		s.fault.Down = *req.Down
	}
	if req.RequireHMACSecret != nil {
		s.fault.RequireHMACSecret = *req.RequireHMACSecret
	}
	if req.ResetStats != nil && *req.ResetStats {
		s.stats.TotalRequests = 0
		s.stats.AcceptedCount = 0
		s.stats.FailedCount = 0
		s.stats.DeliveryCounts = make(map[string]int)
	}
	snap := s.snapshotLocked()
	s.mu.Unlock()

	writeJSON(w, http.StatusOK, snap)
}

func (s *mockWebhookServer) handleAdminStats(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	snap := s.snapshotLocked()
	s.mu.Unlock()

	writeJSON(w, http.StatusOK, snap)
}

func (s *mockWebhookServer) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	down := s.fault.Down
	s.mu.Unlock()

	if down {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"status": "down",
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status": "ok",
	})
}

func (s *mockWebhookServer) snapshotLocked() StatsSnapshot {
	counts := make(map[string]int, len(s.stats.DeliveryCounts))
	for k, v := range s.stats.DeliveryCounts {
		counts[k] = v
	}
	return StatsSnapshot{
		TotalRequests:    s.stats.TotalRequests,
		AcceptedCount:    s.stats.AcceptedCount,
		FailedCount:      s.stats.FailedCount,
		UniqueEventCount: len(counts),
		DeliveryCounts:   counts,
		Fault:            s.fault,
	}
}

func extractEventID(body []byte, header http.Header) string {
	if len(body) > 0 {
		var env webhookEventEnvelope
		if err := json.Unmarshal(body, &env); err == nil {
			if id := strings.TrimSpace(env.EventID); id != "" {
				return id
			}
			if id := strings.TrimSpace(env.EventIDSnake); id != "" {
				return id
			}
		}
	}
	return strings.TrimSpace(header.Get("X-GoTrade-Event-ID"))
}

func verifyHMAC(secret string, body []byte, sigHeader string) bool {
	sig := strings.TrimSpace(sigHeader)
	sig = strings.TrimPrefix(sig, "sha256=")
	if sig == "" {
		return false
	}
	provided, err := hex.DecodeString(sig)
	if err != nil {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write(body)
	expected := mac.Sum(nil)
	return hmac.Equal(provided, expected)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	data, err := json.Marshal(payload)
	if err != nil {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"failed to encode response"}`))
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(data)
}

func main() {
	addr := strings.TrimSpace(os.Getenv("MOCK_WEBHOOK_ADDR"))
	if addr == "" {
		addr = defaultAddr
	}

	mockSrv := newMockWebhookServer()
	httpSrv := &http.Server{
		Addr:              addr,
		Handler:           mockSrv.routes(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	errCh := make(chan error, 1)
	go func() {
		log.Printf("mockwebhook listening on %s", addr)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
		close(errCh)
	}()

	select {
	case err := <-errCh:
		if err != nil {
			log.Fatalf("mockwebhook server error: %v", err)
		}
	case <-ctx.Done():
		log.Printf("mockwebhook shutting down...")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := httpSrv.Shutdown(shutdownCtx); err != nil {
			log.Printf("mockwebhook graceful shutdown error: %v", err)
		}
		log.Printf("mockwebhook stopped")
	}
}

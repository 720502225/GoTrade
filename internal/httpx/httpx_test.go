package httpx

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"gotrade/internal/model"
)

func init() {
	gin.SetMode(gin.TestMode)
}

func TestErrorSanitizesInternalServerErrorAndLogsDetails(t *testing.T) {
	var logBuf bytes.Buffer
	origOut := log.Writer()
	log.SetOutput(&logBuf)
	defer log.SetOutput(origOut)

	r := gin.New()
	secretDBErr := errors.New("Error 1045 (28000): Access denied for user 'gotrade'@'10.0.0.5' (using password: YES)")
	r.GET("/api/v1/orders/:id", func(c *gin.Context) {
		Error(c, secretDBErr)
	})

	req := httptest.NewRequest(http.MethodGet, "/api/v1/orders/42", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want %d", w.Code, http.StatusInternalServerError)
	}

	var env Envelope
	if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if env.Code != "INTERNAL_ERROR" {
		t.Fatalf("code = %q, want INTERNAL_ERROR", env.Code)
	}
	if env.Message != "internal server error" {
		t.Fatalf("message = %q, want %q", env.Message, "internal server error")
	}
	if strings.Contains(w.Body.String(), "1045") || strings.Contains(w.Body.String(), "10.0.0.5") {
		t.Fatalf("raw internal error leaked to client: %s", w.Body.String())
	}

	logged := logBuf.String()
	if !strings.Contains(logged, "path=/api/v1/orders/:id") || !strings.Contains(logged, "Error 1045") {
		t.Fatalf("expected server-side log with path and raw error, got: %q", logged)
	}
}

func TestErrorPreservesDomainSentinelMessages(t *testing.T) {
	cases := []struct {
		name       string
		err        error
		wantStatus int
		wantCode   string
	}{
		{
			name:       "bad request wrapped",
			err:        fmt.Errorf("%w: quantity must be positive", model.ErrBadRequest),
			wantStatus: http.StatusBadRequest,
			wantCode:   "BAD_REQUEST",
		},
		{
			name:       "not found",
			err:        fmt.Errorf("%w: order not found", model.ErrNotFound),
			wantStatus: http.StatusNotFound,
			wantCode:   "NOT_FOUND",
		},
		{
			name:       "insufficient stock",
			err:        model.ErrInsufficientStock,
			wantStatus: http.StatusUnprocessableEntity,
			wantCode:   "INSUFFICIENT_STOCK",
		},
		{
			name:       "rate limited",
			err:        model.ErrRateLimited,
			wantStatus: http.StatusTooManyRequests,
			wantCode:   "RATE_LIMITED",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := gin.New()
			r.GET("/test", func(c *gin.Context) {
				Error(c, tc.err)
			})

			req := httptest.NewRequest(http.MethodGet, "/test", nil)
			w := httptest.NewRecorder()
			r.ServeHTTP(w, req)

			if w.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d", w.Code, tc.wantStatus)
			}
			var env Envelope
			if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil {
				t.Fatalf("unmarshal response: %v", err)
			}
			if env.Code != tc.wantCode {
				t.Fatalf("code = %q, want %q", env.Code, tc.wantCode)
			}
			if env.Message != tc.err.Error() {
				t.Fatalf("message = %q, want %q", env.Message, tc.err.Error())
			}
		})
	}
}

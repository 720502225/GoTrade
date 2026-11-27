package payment

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

	"gotrade/internal/config"
	"gotrade/internal/httpx"
	"gotrade/internal/model"
)

const (
	paymentSignatureHeader = "X-Payment-Signature"
	maxCallbackBodyBytes   = 1 << 20 // 1 MiB
)

type demoCompleteRequest struct {
	Succeed *bool  `json:"succeed"`
	Status  string `json:"status"`
}

// Handler exposes authenticated, internal signed callback, and dev/test demo payment HTTP endpoints.
type Handler struct {
	svc       *Service
	cfg       config.Config
	getUserID func(*gin.Context) uint64
}

// NewHandler constructs a new payment Handler.
func NewHandler(svc *Service, cfg config.Config, getUserID func(*gin.Context) uint64) *Handler {
	return &Handler{
		svc:       svc,
		cfg:       cfg,
		getUserID: getUserID,
	}
}

// RegisterAuthenticatedRoutes mounts customer payment and refund endpoints on authed.
func (h *Handler) RegisterAuthenticatedRoutes(authed *gin.RouterGroup) {
	authed.POST("/orders/:id/payments", h.CreatePayment)
	authed.GET("/orders/:id/payment", h.GetLatestPayment)
	authed.GET("/orders/:id/refund", h.GetOrderRefund)
}

// RegisterInternalRoutes mounts the HMAC-SHA256 verified internal payment callback endpoint.
func (h *Handler) RegisterInternalRoutes(public *gin.RouterGroup) {
	public.POST("/internal/payment-callbacks", h.HandleCallback)
}

// RegisterDemoRoutes mounts demo payment completion endpoints only in dev or test environments.
func (h *Handler) RegisterDemoRoutes(authed *gin.RouterGroup) {
	env := strings.ToLower(strings.TrimSpace(h.cfg.AppEnv))
	if env != "dev" && env != "test" {
		return
	}
	authed.POST("/demo/payments/:paymentNo/complete", h.DemoCompletePayment)
}

// CreatePayment handles POST /orders/:id/payments.
func (h *Handler) CreatePayment(c *gin.Context) {
	orderID, err := parseUintID(c.Param("id"))
	if err != nil {
		httpx.Error(c, err)
		return
	}

	pr, err := h.svc.CreatePayment(c.Request.Context(), h.userID(c), orderID)
	if err != nil {
		httpx.Error(c, err)
		return
	}

	httpx.Created(c, pr)
}

// GetLatestPayment handles GET /orders/:id/payment.
func (h *Handler) GetLatestPayment(c *gin.Context) {
	orderID, err := parseUintID(c.Param("id"))
	if err != nil {
		httpx.Error(c, err)
		return
	}

	pr, err := h.svc.GetLatestPayment(c.Request.Context(), h.userID(c), orderID)
	if err != nil {
		httpx.Error(c, err)
		return
	}

	httpx.OK(c, pr)
}

// GetOrderRefund handles GET /orders/:id/refund.
func (h *Handler) GetOrderRefund(c *gin.Context) {
	orderID, err := parseUintID(c.Param("id"))
	if err != nil {
		httpx.Error(c, err)
		return
	}

	rr, err := h.svc.GetOrderRefund(c.Request.Context(), h.userID(c), orderID)
	if err != nil {
		httpx.Error(c, err)
		return
	}

	httpx.OK(c, rr)
}

// HandleCallback handles POST /internal/payment-callbacks with mandatory X-Payment-Signature verification.
func (h *Handler) HandleCallback(c *gin.Context) {
	rawBody, err := io.ReadAll(io.LimitReader(c.Request.Body, maxCallbackBodyBytes+1))
	if err != nil {
		httpx.Error(c, fmt.Errorf("%w: failed to read callback body", model.ErrBadRequest))
		return
	}
	if len(rawBody) > maxCallbackBodyBytes {
		httpx.Error(c, fmt.Errorf("%w: callback payload too large", model.ErrBadRequest))
		return
	}

	sig := c.GetHeader(paymentSignatureHeader)
	if !VerifySignature(h.cfg.PaymentHMACSecret, rawBody, sig) {
		httpx.Error(c, fmt.Errorf("%w: invalid %s", model.ErrUnauthorized, paymentSignatureHeader))
		return
	}

	var req CallbackRequest
	if err := json.Unmarshal(rawBody, &req); err != nil {
		httpx.Error(c, fmt.Errorf("%w: %v", model.ErrBadRequest, err))
		return
	}

	res, err := h.svc.HandleCallback(c.Request.Context(), req)
	if err != nil {
		httpx.Error(c, err)
		return
	}

	httpx.OK(c, res)
}

// DemoCompletePayment handles POST /demo/payments/:paymentNo/complete in dev/test environments.
func (h *Handler) DemoCompletePayment(c *gin.Context) {
	paymentNo := strings.TrimSpace(c.Param("paymentNo"))
	if paymentNo == "" {
		httpx.Error(c, fmt.Errorf("%w: paymentNo is required", model.ErrBadRequest))
		return
	}

	rawBody, err := io.ReadAll(io.LimitReader(c.Request.Body, maxCallbackBodyBytes+1))
	if err != nil {
		httpx.Error(c, fmt.Errorf("%w: failed to read request body", model.ErrBadRequest))
		return
	}
	if len(rawBody) > maxCallbackBodyBytes {
		httpx.Error(c, fmt.Errorf("%w: request body too large", model.ErrBadRequest))
		return
	}

	succeed := true
	if trimmed := bytes.TrimSpace(rawBody); len(trimmed) > 0 {
		var req demoCompleteRequest
		if err := json.Unmarshal(trimmed, &req); err != nil {
			httpx.Error(c, fmt.Errorf("%w: %v", model.ErrBadRequest, err))
			return
		}
		if req.Succeed != nil {
			succeed = *req.Succeed
		} else if status := strings.ToUpper(strings.TrimSpace(req.Status)); status != "" {
			switch status {
			case model.PaymentStatusSucceeded:
				succeed = true
			case model.PaymentStatusFailed:
				succeed = false
			default:
				httpx.Error(c, fmt.Errorf("%w: status must be SUCCEEDED or FAILED", model.ErrBadRequest))
				return
			}
		}
	} else if q := strings.TrimSpace(c.Query("succeed")); q != "" {
		parsed, err := strconv.ParseBool(q)
		if err != nil {
			httpx.Error(c, fmt.Errorf("%w: invalid succeed query parameter", model.ErrBadRequest))
			return
		}
		succeed = parsed
	}

	res, err := h.svc.DemoCompletePayment(c.Request.Context(), h.userID(c), paymentNo, succeed)
	if err != nil {
		httpx.Error(c, err)
		return
	}

	httpx.OK(c, res)
}

func (h *Handler) userID(c *gin.Context) uint64 {
	if h.getUserID == nil {
		return 0
	}
	return h.getUserID(c)
}

func parseUintID(raw string) (uint64, error) {
	id, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || id == 0 {
		return 0, fmt.Errorf("%w: invalid id parameter", model.ErrBadRequest)
	}
	return id, nil
}

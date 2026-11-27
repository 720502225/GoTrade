package order

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

	"gotrade/internal/httpx"
	"gotrade/internal/model"
)

// Handler exposes authenticated HTTP endpoints for trade orders.
type Handler struct {
	svc       *Service
	getUserID func(*gin.Context) uint64
}

// NewHandler constructs a new order Handler.
func NewHandler(svc *Service, getUserID func(*gin.Context) uint64) *Handler {
	return &Handler{
		svc:       svc,
		getUserID: getUserID,
	}
}

// RegisterRoutes mounts authenticated order endpoints on authed.
// When orderRateLimit is non-nil, it is attached to POST /orders.
func (h *Handler) RegisterRoutes(authed *gin.RouterGroup, orderRateLimit gin.HandlerFunc) {
	if orderRateLimit != nil {
		authed.POST("/orders", orderRateLimit, h.CreateOrder)
	} else {
		authed.POST("/orders", h.CreateOrder)
	}
	authed.GET("/orders", h.ListOrders)
	authed.GET("/orders/:id", h.GetOrder)
	authed.POST("/orders/:id/cancel", h.CancelOrder)
}

// CreateOrder handles POST /orders.
func (h *Handler) CreateOrder(c *gin.Context) {
	var req CreateOrderRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		httpx.Error(c, fmt.Errorf("%w: %v", model.ErrBadRequest, err))
		return
	}
	req.IdempotencyKey = strings.TrimSpace(c.GetHeader("Idempotency-Key"))

	res, err := h.svc.CreateOrder(c.Request.Context(), h.userID(c), req)
	if err != nil {
		httpx.Error(c, err)
		return
	}

	if res.Replayed {
		httpx.OK(c, res.Order)
		return
	}
	httpx.Created(c, res.Order)
}

// ListOrders handles GET /orders.
func (h *Handler) ListOrders(c *gin.Context) {
	limit := defaultListLimit
	if raw := c.Query("limit"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 0 {
			httpx.Error(c, fmt.Errorf("%w: limit must be a positive integer", model.ErrBadRequest))
			return
		}
		limit = parsed
	}

	offset := 0
	if raw := c.Query("offset"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 0 {
			httpx.Error(c, fmt.Errorf("%w: offset must be a non-negative integer", model.ErrBadRequest))
			return
		}
		offset = parsed
	}

	orders, err := h.svc.ListOrders(c.Request.Context(), h.userID(c), limit, offset)
	if err != nil {
		httpx.Error(c, err)
		return
	}

	httpx.OK(c, orders)
}

// GetOrder handles GET /orders/:id.
func (h *Handler) GetOrder(c *gin.Context) {
	orderID, err := parseUintID(c.Param("id"))
	if err != nil {
		httpx.Error(c, err)
		return
	}

	ord, err := h.svc.GetOrder(c.Request.Context(), h.userID(c), orderID)
	if err != nil {
		httpx.Error(c, err)
		return
	}

	httpx.OK(c, ord)
}

// CancelOrder handles POST /orders/:id/cancel.
func (h *Handler) CancelOrder(c *gin.Context) {
	orderID, err := parseUintID(c.Param("id"))
	if err != nil {
		httpx.Error(c, err)
		return
	}

	ord, err := h.svc.CancelOrder(c.Request.Context(), h.userID(c), orderID, model.CancelReasonUser)
	if err != nil {
		httpx.Error(c, err)
		return
	}

	httpx.OK(c, ord)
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

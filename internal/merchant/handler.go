package merchant

import (
	"fmt"
	"strconv"

	"github.com/gin-gonic/gin"

	"gotrade/internal/auth"
	"gotrade/internal/httpx"
	"gotrade/internal/model"
)

// CreateMerchantRequest represents the payload for POST /merchants.
type CreateMerchantRequest struct {
	Name          string `json:"name" binding:"required"`
	WebhookURL    string `json:"webhookUrl"`
	WebhookSecret string `json:"webhookSecret"`
}

// CreateMerchantResponse represents the response data for POST /merchants.
type CreateMerchantResponse struct {
	Merchant *model.Merchant `json:"merchant"`
	Token    string          `json:"token"`
}

// UpdateWebhookRequest represents the payload for PATCH /merchant/webhook.
type UpdateWebhookRequest struct {
	WebhookURL    string `json:"webhookUrl"`
	WebhookSecret string `json:"webhookSecret"`
}

// Handler exposes HTTP endpoints for merchant management.
type Handler struct {
	svc *Service
}

// NewHandler constructs a new merchant Handler.
func NewHandler(svc *Service) *Handler {
	return &Handler{svc: svc}
}

// RegisterAuthenticatedRoutes mounts endpoints accessible to any authenticated user.
func (h *Handler) RegisterAuthenticatedRoutes(r *gin.RouterGroup) {
	r.POST("/merchants", h.CreateMerchant)
}

// RegisterMerchantRoutes mounts endpoints restricted to authenticated merchants.
func (h *Handler) RegisterMerchantRoutes(r *gin.RouterGroup) {
	r.PATCH("/merchant/webhook", h.UpdateWebhook)
	r.GET("/merchant/webhook-deliveries", h.ListWebhookDeliveries)
}

// CreateMerchant handles POST /merchants.
func (h *Handler) CreateMerchant(c *gin.Context) {
	var req CreateMerchantRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		httpx.Error(c, fmt.Errorf("%w: %v", model.ErrBadRequest, err))
		return
	}

	m, token, err := h.svc.CreateMerchant(
		c.Request.Context(),
		auth.GetUserID(c),
		req.Name,
		req.WebhookURL,
		req.WebhookSecret,
	)
	if err != nil {
		httpx.Error(c, err)
		return
	}

	httpx.Created(c, CreateMerchantResponse{
		Merchant: m,
		Token:    token,
	})
}

// UpdateWebhook handles PATCH /merchant/webhook.
func (h *Handler) UpdateWebhook(c *gin.Context) {
	var req UpdateWebhookRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		httpx.Error(c, fmt.Errorf("%w: %v", model.ErrBadRequest, err))
		return
	}

	m, err := h.svc.UpdateWebhook(
		c.Request.Context(),
		auth.GetUserID(c),
		req.WebhookURL,
		req.WebhookSecret,
	)
	if err != nil {
		httpx.Error(c, err)
		return
	}

	httpx.OK(c, m)
}

// ListWebhookDeliveries handles GET /merchant/webhook-deliveries.
func (h *Handler) ListWebhookDeliveries(c *gin.Context) {
	limit := 50
	if raw := c.Query("limit"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed <= 0 {
			httpx.Error(c, fmt.Errorf("%w: limit must be a positive integer", model.ErrBadRequest))
			return
		}
		limit = parsed
	}

	deliveries, err := h.svc.ListWebhookDeliveries(c.Request.Context(), auth.GetUserID(c), limit)
	if err != nil {
		httpx.Error(c, err)
		return
	}

	httpx.OK(c, deliveries)
}

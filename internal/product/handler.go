package product

import (
	"fmt"
	"strconv"

	"github.com/gin-gonic/gin"

	"gotrade/internal/auth"
	"gotrade/internal/httpx"
	"gotrade/internal/model"
)

// AdjustStockRequest represents the payload for POST /merchant/skus/:id/stock-adjustments.
type AdjustStockRequest struct {
	Delta int `json:"delta" binding:"required"`
}

// Handler exposes public and merchant HTTP endpoints for product SKUs.
type Handler struct {
	svc *Service
}

// NewHandler constructs a new product Handler.
func NewHandler(svc *Service) *Handler {
	return &Handler{svc: svc}
}

// RegisterPublicRoutes mounts public SKU browsing endpoints.
func (h *Handler) RegisterPublicRoutes(r *gin.RouterGroup) {
	r.GET("/skus", h.ListPublicSKUs)
	r.GET("/skus/:id", h.GetSKUDetail)
}

// RegisterMerchantRoutes mounts merchant SKU management endpoints.
func (h *Handler) RegisterMerchantRoutes(r *gin.RouterGroup) {
	r.POST("/merchant/skus", h.CreateSKU)
	r.PATCH("/merchant/skus/:id", h.UpdateSKU)
	r.POST("/merchant/skus/:id/stock-adjustments", h.AdjustStock)
}

// ListPublicSKUs handles GET /skus.
func (h *Handler) ListPublicSKUs(c *gin.Context) {
	limit := 20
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

	skus, err := h.svc.ListPublicSKUs(c.Request.Context(), limit, offset)
	if err != nil {
		httpx.Error(c, err)
		return
	}

	httpx.OK(c, skus)
}

// GetSKUDetail handles GET /skus/:id.
func (h *Handler) GetSKUDetail(c *gin.Context) {
	skuID, err := parseUintID(c.Param("id"))
	if err != nil {
		httpx.Error(c, err)
		return
	}

	detail, err := h.svc.GetSKUDetail(c.Request.Context(), skuID)
	if err != nil {
		httpx.Error(c, err)
		return
	}

	httpx.OK(c, detail)
}

// CreateSKU handles POST /merchant/skus.
func (h *Handler) CreateSKU(c *gin.Context) {
	var req CreateSKURequest
	if err := c.ShouldBindJSON(&req); err != nil {
		httpx.Error(c, fmt.Errorf("%w: %v", model.ErrBadRequest, err))
		return
	}

	detail, err := h.svc.CreateSKU(c.Request.Context(), auth.GetUserID(c), req)
	if err != nil {
		httpx.Error(c, err)
		return
	}

	httpx.Created(c, detail)
}

// UpdateSKU handles PATCH /merchant/skus/:id.
func (h *Handler) UpdateSKU(c *gin.Context) {
	skuID, err := parseUintID(c.Param("id"))
	if err != nil {
		httpx.Error(c, err)
		return
	}

	var req UpdateSKURequest
	if err := c.ShouldBindJSON(&req); err != nil {
		httpx.Error(c, fmt.Errorf("%w: %v", model.ErrBadRequest, err))
		return
	}

	sku, err := h.svc.UpdateSKU(c.Request.Context(), auth.GetUserID(c), skuID, req)
	if err != nil {
		httpx.Error(c, err)
		return
	}

	httpx.OK(c, sku)
}

// AdjustStock handles POST /merchant/skus/:id/stock-adjustments.
func (h *Handler) AdjustStock(c *gin.Context) {
	skuID, err := parseUintID(c.Param("id"))
	if err != nil {
		httpx.Error(c, err)
		return
	}

	var req AdjustStockRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		httpx.Error(c, fmt.Errorf("%w: %v", model.ErrBadRequest, err))
		return
	}

	inv, err := h.svc.AdjustStock(c.Request.Context(), auth.GetUserID(c), skuID, req.Delta)
	if err != nil {
		httpx.Error(c, err)
		return
	}

	httpx.OK(c, inv)
}

func parseUintID(raw string) (uint64, error) {
	id, err := strconv.ParseUint(raw, 10, 64)
	if err != nil || id == 0 {
		return 0, fmt.Errorf("%w: invalid id parameter", model.ErrBadRequest)
	}
	return id, nil
}

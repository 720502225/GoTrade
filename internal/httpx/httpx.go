package httpx

import (
	"errors"
	"log"
	"net/http"

	"github.com/gin-gonic/gin"
	"gotrade/internal/model"
)

type Envelope struct {
	Code    string `json:"code"`
	Message string `json:"message,omitempty"`
	Data    any    `json:"data,omitempty"`
}

func OK(c *gin.Context, data any) {
	c.JSON(http.StatusOK, Envelope{Code: "OK", Data: data})
}

func Created(c *gin.Context, data any) {
	c.JSON(http.StatusCreated, Envelope{Code: "CREATED", Data: data})
}

func Error(c *gin.Context, err error) {
	status, code := mapError(err)
	if status == http.StatusInternalServerError {
		log.Printf("ERROR: internal server error path=%s err=%v", c.FullPath(), err)
		c.JSON(status, Envelope{Code: code, Message: "internal server error"})
		return
	}
	c.JSON(status, Envelope{Code: code, Message: err.Error()})
}

func AbortError(c *gin.Context, status int, code, msg string) {
	c.AbortWithStatusJSON(status, Envelope{Code: code, Message: msg})
}

func mapError(err error) (int, string) {
	switch {
	case errors.Is(err, model.ErrBadRequest):
		return http.StatusBadRequest, "BAD_REQUEST"
	case errors.Is(err, model.ErrUnauthorized):
		return http.StatusUnauthorized, "UNAUTHORIZED"
	case errors.Is(err, model.ErrForbidden):
		return http.StatusForbidden, "FORBIDDEN"
	case errors.Is(err, model.ErrNotFound):
		return http.StatusNotFound, "NOT_FOUND"
	case errors.Is(err, model.ErrPriceChanged):
		return http.StatusConflict, "PRICE_CHANGED"
	case errors.Is(err, model.ErrIdempotencyClash):
		return http.StatusConflict, "IDEMPOTENCY_CONFLICT"
	case errors.Is(err, model.ErrInvalidState):
		return http.StatusConflict, "INVALID_STATE"
	case errors.Is(err, model.ErrConflict):
		return http.StatusConflict, "CONFLICT"
	case errors.Is(err, model.ErrInsufficientStock):
		return http.StatusUnprocessableEntity, "INSUFFICIENT_STOCK"
	case errors.Is(err, model.ErrSaleNotActive):
		return http.StatusUnprocessableEntity, "SALE_NOT_ACTIVE"
	case errors.Is(err, model.ErrRateLimited):
		return http.StatusTooManyRequests, "RATE_LIMITED"
	default:
		return http.StatusInternalServerError, "INTERNAL_ERROR"
	}
}

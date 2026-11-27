package model

import (
	"errors"
	"time"
)

// Roles
const (
	RoleCustomer = "CUSTOMER"
	RoleMerchant = "MERCHANT"
	RoleAdmin    = "ADMIN"
)

// SKU Status & Sale Mode
const (
	SKUStatusDraft   = "DRAFT"
	SKUStatusOnSale  = "ON_SALE"
	SKUStatusOffSale = "OFF_SALE"

	SaleModeNormal = "NORMAL"
	SaleModeFlash  = "FLASH"
)

// Order Status & Cancel Reason
const (
	OrderStatusPendingPayment = "PENDING_PAYMENT"
	OrderStatusPaid           = "PAID"
	OrderStatusCanceled       = "CANCELED"

	CancelReasonUser    = "USER_CANCEL"
	CancelReasonTimeout = "TIMEOUT"
)

// Payment Status
const (
	PaymentStatusInit      = "INIT"
	PaymentStatusPaying    = "PAYING"
	PaymentStatusSucceeded = "SUCCEEDED"
	PaymentStatusFailed    = "FAILED"
	PaymentStatusClosed    = "CLOSED"
)

// Refund Reason & Status
const (
	RefundReasonLatePayment = "LATE_PAYMENT"

	RefundStatusPending   = "PENDING"
	RefundStatusSucceeded = "SUCCEEDED"
	RefundStatusFailed    = "FAILED"
)

// Outbox & Webhook Delivery Status
const (
	EventTypePaymentSucceeded = "PAYMENT_SUCCEEDED"
	AggregateTypeOrder        = "TRADE_ORDER"

	OutboxStatusPending  = "PENDING"
	OutboxStatusInFlight = "IN_FLIGHT"
	OutboxStatusSent     = "SENT"
	OutboxStatusDead     = "DEAD"

	DeliveryStatusPending   = "PENDING"
	DeliveryStatusRetrying  = "RETRYING"
	DeliveryStatusSucceeded = "SUCCEEDED"
	DeliveryStatusDead      = "DEAD"
)

// Sentinel errors mapped cleanly to HTTP status codes by httpx.
var (
	ErrUnauthorized      = errors.New("unauthorized")
	ErrForbidden         = errors.New("forbidden")
	ErrNotFound          = errors.New("not found")
	ErrBadRequest        = errors.New("bad request")
	ErrConflict          = errors.New("conflict")
	ErrPriceChanged      = errors.New("sku price changed")
	ErrIdempotencyClash  = errors.New("idempotency key reused with different payload")
	ErrInsufficientStock = errors.New("insufficient stock")
	ErrSaleNotActive     = errors.New("sku is not on sale or outside flash sale window")
	ErrInvalidState      = errors.New("invalid state transition")
	ErrRateLimited       = errors.New("rate limit exceeded")
)

type User struct {
	ID           uint64    `db:"id" json:"id"`
	Username     string    `db:"username" json:"username"`
	PasswordHash string    `db:"password_hash" json:"-"`
	Role         string    `db:"role" json:"role"`
	Status       string    `db:"status" json:"status"`
	CreatedAt    time.Time `db:"created_at" json:"createdAt"`
	UpdatedAt    time.Time `db:"updated_at" json:"updatedAt"`
}

type Merchant struct {
	ID            uint64    `db:"id" json:"id"`
	OwnerUserID   uint64    `db:"owner_user_id" json:"ownerUserId"`
	Name          string    `db:"name" json:"name"`
	WebhookURL    string    `db:"webhook_url" json:"webhookUrl"`
	WebhookSecret string    `db:"webhook_secret" json:"webhookSecret,omitempty"`
	Status        string    `db:"status" json:"status"`
	CreatedAt     time.Time `db:"created_at" json:"createdAt"`
	UpdatedAt     time.Time `db:"updated_at" json:"updatedAt"`
}

type ProductSKU struct {
	ID          uint64     `db:"id" json:"id"`
	MerchantID  uint64     `db:"merchant_id" json:"merchantId"`
	Title       string     `db:"title" json:"title"`
	PriceFen    int64      `db:"price_fen" json:"priceFen"`
	Status      string     `db:"status" json:"status"`
	SaleMode    string     `db:"sale_mode" json:"saleMode"`
	SaleStartAt *time.Time `db:"sale_start_at" json:"saleStartAt,omitempty"`
	SaleEndAt   *time.Time `db:"sale_end_at" json:"saleEndAt,omitempty"`
	Version     int        `db:"version" json:"version"`
	CreatedAt   time.Time  `db:"created_at" json:"createdAt"`
	UpdatedAt   time.Time  `db:"updated_at" json:"updatedAt"`
}

type SKUInventory struct {
	SKUID      uint64    `db:"sku_id" json:"skuId"`
	TotalStock int       `db:"total_stock" json:"totalStock"`
	Available  int       `db:"available" json:"available"`
	Reserved   int       `db:"reserved" json:"reserved"`
	Sold       int       `db:"sold" json:"sold"`
	UpdatedAt  time.Time `db:"updated_at" json:"updatedAt"`
}

type SKUDetail struct {
	SKU       ProductSKU   `json:"sku"`
	Inventory SKUInventory `json:"inventory"`
	CacheHit  bool         `json:"cacheHit"`
}

type TradeOrder struct {
	ID               uint64     `db:"id" json:"id"`
	OrderNo          string     `db:"order_no" json:"orderNo"`
	UserID           uint64     `db:"user_id" json:"userId"`
	MerchantID       uint64     `db:"merchant_id" json:"merchantId"`
	SKUID            uint64     `db:"sku_id" json:"skuId"`
	SKUTitleSnapshot string     `db:"sku_title_snapshot" json:"skuTitleSnapshot"`
	UnitPriceFen     int64      `db:"unit_price_fen" json:"unitPriceFen"`
	Quantity         int        `db:"quantity" json:"quantity"`
	TotalAmountFen   int64      `db:"total_amount_fen" json:"totalAmountFen"`
	Status           string     `db:"status" json:"status"`
	IdempotencyKey   string     `db:"idempotency_key" json:"idempotencyKey"`
	RequestHash      string     `db:"request_hash" json:"-"`
	ExpiresAt        time.Time  `db:"expires_at" json:"expiresAt"`
	PaidAt           *time.Time `db:"paid_at" json:"paidAt,omitempty"`
	CanceledAt       *time.Time `db:"canceled_at" json:"canceledAt,omitempty"`
	CancelReason     *string    `db:"cancel_reason" json:"cancelReason,omitempty"`
	CreatedAt        time.Time  `db:"created_at" json:"createdAt"`
	UpdatedAt        time.Time  `db:"updated_at" json:"updatedAt"`
}

type PaymentRecord struct {
	ID             uint64     `db:"id" json:"id"`
	OrderID        uint64     `db:"order_id" json:"orderId"`
	PaymentNo      string     `db:"payment_no" json:"paymentNo"`
	AmountFen      int64      `db:"amount_fen" json:"amountFen"`
	Status         string     `db:"status" json:"status"`
	GatewayTradeNo *string    `db:"gateway_trade_no" json:"gatewayTradeNo,omitempty"`
	SucceededAt    *time.Time `db:"succeeded_at" json:"succeededAt,omitempty"`
	CreatedAt      time.Time  `db:"created_at" json:"createdAt"`
	UpdatedAt      time.Time  `db:"updated_at" json:"updatedAt"`
}

type RefundRecord struct {
	ID              uint64     `db:"id" json:"id"`
	OrderID         uint64     `db:"order_id" json:"orderId"`
	PaymentRecordID uint64     `db:"payment_record_id" json:"paymentRecordId"`
	RefundNo        string     `db:"refund_no" json:"refundNo"`
	AmountFen       int64      `db:"amount_fen" json:"amountFen"`
	Reason          string     `db:"reason" json:"reason"`
	Status          string     `db:"status" json:"status"`
	FinishedAt      *time.Time `db:"finished_at" json:"finishedAt,omitempty"`
	CreatedAt       time.Time  `db:"created_at" json:"createdAt"`
	UpdatedAt       time.Time  `db:"updated_at" json:"updatedAt"`
}

type OutboxEvent struct {
	EventID       string     `db:"event_id" json:"eventId"`
	EventType     string     `db:"event_type" json:"eventType"`
	AggregateType string     `db:"aggregate_type" json:"aggregateType"`
	AggregateID   uint64     `db:"aggregate_id" json:"aggregateId"`
	Topic         string     `db:"topic" json:"topic"`
	Payload       string     `db:"payload" json:"payload"`
	Status        string     `db:"status" json:"status"`
	Attempts      int        `db:"attempts" json:"attempts"`
	NextRetryAt   time.Time  `db:"next_retry_at" json:"nextRetryAt"`
	LockedUntil   *time.Time `db:"locked_until" json:"lockedUntil,omitempty"`
	LastError     *string    `db:"last_error" json:"lastError,omitempty"`
	CreatedAt     time.Time  `db:"created_at" json:"createdAt"`
	UpdatedAt     time.Time  `db:"updated_at" json:"updatedAt"`
}

type WebhookDelivery struct {
	ID             uint64     `db:"id" json:"id"`
	EventID        string     `db:"event_id" json:"eventId"`
	MerchantID     uint64     `db:"merchant_id" json:"merchantId"`
	OrderID        uint64     `db:"order_id" json:"orderId"`
	TargetURL      string     `db:"target_url" json:"targetUrl"`
	Payload        string     `db:"payload" json:"payload"`
	Status         string     `db:"status" json:"status"`
	Attempts       int        `db:"attempts" json:"attempts"`
	LastHTTPStatus *int       `db:"last_http_status" json:"lastHttpStatus,omitempty"`
	LastError      *string    `db:"last_error" json:"lastError,omitempty"`
	DeliveredAt    *time.Time `db:"delivered_at" json:"deliveredAt,omitempty"`
	CreatedAt      time.Time  `db:"created_at" json:"createdAt"`
	UpdatedAt      time.Time  `db:"updated_at" json:"updatedAt"`
}

// PaymentSucceededPayload is serialized inside outbox_event.payload and Kafka message value.
type PaymentSucceededPayload struct {
	EventID        string    `json:"eventId"`
	OrderID        uint64    `json:"orderId"`
	OrderNo        string    `json:"orderNo"`
	MerchantID     uint64    `json:"merchantId"`
	UserID         uint64    `json:"userId"`
	SKUID          uint64    `json:"skuId"`
	Quantity       int       `json:"quantity"`
	TotalAmountFen int64     `json:"totalAmountFen"`
	PaymentNo      string    `json:"paymentNo"`
	GatewayTradeNo string    `json:"gatewayTradeNo"`
	PaidAt         time.Time `json:"paidAt"`
}

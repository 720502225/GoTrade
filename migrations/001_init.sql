-- GoTrade V2 MySQL 8.0+ Schema
-- Strict conventions: UTC DATETIME(3), money in integer fen (BIGINT),
-- ZERO physical FOREIGN KEYs (prevent high-concurrency parent S-lock deadlocks),
-- ZERO MySQL ENUMs (use VARCHAR(32) for zero-DDL extensibility).

CREATE DATABASE IF NOT EXISTS gotrade CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
USE gotrade;

CREATE TABLE IF NOT EXISTS app_user (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  username VARCHAR(64) NOT NULL,
  password_hash VARCHAR(255) NOT NULL,
  role VARCHAR(32) NOT NULL DEFAULT 'CUSTOMER',
  status VARCHAR(32) NOT NULL DEFAULT 'ACTIVE',
  created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  UNIQUE KEY uk_user_username (username)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS merchant (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  owner_user_id BIGINT UNSIGNED NOT NULL,
  name VARCHAR(128) NOT NULL,
  webhook_url VARCHAR(512) NOT NULL DEFAULT '',
  webhook_secret VARCHAR(128) NOT NULL DEFAULT '',
  status VARCHAR(32) NOT NULL DEFAULT 'ACTIVE',
  created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  UNIQUE KEY uk_merchant_owner (owner_user_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS product_sku (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  merchant_id BIGINT UNSIGNED NOT NULL,
  title VARCHAR(200) NOT NULL,
  price_fen BIGINT NOT NULL,
  status VARCHAR(32) NOT NULL DEFAULT 'DRAFT',
  sale_mode VARCHAR(32) NOT NULL DEFAULT 'NORMAL',
  sale_start_at DATETIME(3) NULL,
  sale_end_at DATETIME(3) NULL,
  version INT NOT NULL DEFAULT 0,
  created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  CONSTRAINT chk_sku_price CHECK (price_fen > 0),
  KEY idx_sku_merchant_status (merchant_id, status, id),
  KEY idx_sku_sale (status, sale_mode, sale_start_at)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS sku_inventory (
  sku_id BIGINT UNSIGNED NOT NULL PRIMARY KEY,
  total_stock INT NOT NULL DEFAULT 0,
  available INT NOT NULL DEFAULT 0,
  reserved INT NOT NULL DEFAULT 0,
  sold INT NOT NULL DEFAULT 0,
  updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  CONSTRAINT chk_inventory_nonnegative CHECK (total_stock >= 0 AND available >= 0 AND reserved >= 0 AND sold >= 0),
  CONSTRAINT chk_inventory_balance CHECK (total_stock = available + reserved + sold)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS trade_order (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  order_no VARCHAR(40) NOT NULL,
  user_id BIGINT UNSIGNED NOT NULL,
  merchant_id BIGINT UNSIGNED NOT NULL,
  sku_id BIGINT UNSIGNED NOT NULL,
  sku_title_snapshot VARCHAR(200) NOT NULL,
  unit_price_fen BIGINT NOT NULL,
  quantity INT NOT NULL,
  total_amount_fen BIGINT NOT NULL,
  status VARCHAR(32) NOT NULL DEFAULT 'PENDING_PAYMENT',
  idempotency_key VARCHAR(80) NOT NULL,
  request_hash CHAR(64) NOT NULL,
  expires_at DATETIME(3) NOT NULL,
  paid_at DATETIME(3) NULL,
  canceled_at DATETIME(3) NULL,
  cancel_reason VARCHAR(64) NULL,
  created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  CONSTRAINT chk_order_positive CHECK (unit_price_fen > 0 AND quantity > 0 AND total_amount_fen > 0),
  UNIQUE KEY uk_order_no (order_no),
  UNIQUE KEY uk_user_idempotency (user_id, idempotency_key),
  KEY idx_user_orders (user_id, created_at, id),
  KEY idx_merchant_orders (merchant_id, created_at, id),
  KEY idx_expiring_orders (status, expires_at, id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS payment_record (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  order_id BIGINT UNSIGNED NOT NULL,
  payment_no VARCHAR(40) NOT NULL,
  amount_fen BIGINT NOT NULL,
  status VARCHAR(32) NOT NULL DEFAULT 'INIT',
  gateway_trade_no VARCHAR(80) NULL,
  succeeded_at DATETIME(3) NULL,
  created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  CONSTRAINT chk_payment_amount CHECK (amount_fen > 0),
  UNIQUE KEY uk_payment_no (payment_no),
  UNIQUE KEY uk_gateway_trade (gateway_trade_no),
  KEY idx_payment_order_status (order_id, status, id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS refund_record (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  order_id BIGINT UNSIGNED NOT NULL,
  payment_record_id BIGINT UNSIGNED NOT NULL,
  refund_no VARCHAR(40) NOT NULL,
  amount_fen BIGINT NOT NULL,
  reason VARCHAR(32) NOT NULL DEFAULT 'LATE_PAYMENT',
  status VARCHAR(32) NOT NULL DEFAULT 'PENDING',
  finished_at DATETIME(3) NULL,
  created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  CONSTRAINT chk_refund_amount CHECK (amount_fen > 0),
  UNIQUE KEY uk_refund_no (refund_no),
  UNIQUE KEY uk_refund_payment (payment_record_id),
  KEY idx_refund_order (order_id)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS outbox_event (
  event_id CHAR(36) NOT NULL PRIMARY KEY,
  event_type VARCHAR(64) NOT NULL,
  aggregate_type VARCHAR(40) NOT NULL,
  aggregate_id BIGINT UNSIGNED NOT NULL,
  topic VARCHAR(100) NOT NULL,
  payload JSON NOT NULL,
  status VARCHAR(32) NOT NULL DEFAULT 'PENDING',
  attempts INT NOT NULL DEFAULT 0,
  next_retry_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  locked_until DATETIME(3) NULL,
  last_error VARCHAR(500) NULL,
  created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  CONSTRAINT chk_outbox_attempts CHECK (attempts >= 0),
  KEY idx_outbox_dispatch (status, next_retry_at, created_at),
  KEY idx_outbox_lease (status, locked_until)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS merchant_webhook_delivery (
  id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,
  event_id CHAR(36) NOT NULL,
  merchant_id BIGINT UNSIGNED NOT NULL,
  order_id BIGINT UNSIGNED NOT NULL,
  target_url VARCHAR(512) NOT NULL,
  payload JSON NOT NULL,
  status VARCHAR(32) NOT NULL DEFAULT 'PENDING',
  attempts INT NOT NULL DEFAULT 0,
  last_http_status INT NULL,
  last_error VARCHAR(500) NULL,
  delivered_at DATETIME(3) NULL,
  created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  updated_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3),
  UNIQUE KEY uk_delivery_event_merchant (event_id, merchant_id),
  KEY idx_delivery_merchant_status (merchant_id, status, created_at)
) ENGINE=InnoDB;

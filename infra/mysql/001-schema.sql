-- MySQL 8.0.16+ / InnoDB. UTC timestamps, integer KRW. One order = one unit.
USE timedeal;

CREATE TABLE deals (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    title VARCHAR(160) NOT NULL,
    price_krw BIGINT NOT NULL CHECK (price_krw > 0),
    starts_at DATETIME(6) NOT NULL,
    ends_at DATETIME(6) NOT NULL,
    CHECK (ends_at > starts_at)
) ENGINE=InnoDB;

CREATE TABLE inventory (
    deal_id BIGINT PRIMARY KEY,
    initial_qty INT NOT NULL CHECK (initial_qty > 0),
    available_qty INT NOT NULL,
    version BIGINT NOT NULL DEFAULT 0,
    CHECK (available_qty BETWEEN 0 AND initial_qty),
    FOREIGN KEY (deal_id) REFERENCES deals(id)
) ENGINE=InnoDB;

CREATE TABLE orders (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    deal_id BIGINT NOT NULL,
    buyer_id BIGINT NOT NULL,
    admission_id BINARY(16) NOT NULL UNIQUE,
    price_krw BIGINT NOT NULL CHECK (price_krw > 0),
    status VARCHAR(20) NOT NULL,
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    expires_at DATETIME(6) NOT NULL,
    CHECK (status IN ('RESERVED','PAYING','PAID','EXPIRED','CANCELLED')),
    CHECK (expires_at > created_at),
    UNIQUE KEY uq_deal_buyer (deal_id, buyer_id),
    KEY ix_expiry (status, expires_at, id),
    FOREIGN KEY (deal_id) REFERENCES inventory(deal_id)
) ENGINE=InnoDB;

CREATE TABLE payments (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    order_id BIGINT NOT NULL UNIQUE,
    idempotency_key VARBINARY(128) NOT NULL UNIQUE,
    request_hash BINARY(32) NOT NULL,
    pg_reference VARBINARY(128) UNIQUE,
    amount_krw BIGINT NOT NULL CHECK (amount_krw > 0),
    status VARCHAR(16) NOT NULL,
    updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
    CHECK (status IN ('PENDING','UNKNOWN','APPROVED','DECLINED')),
    CHECK (status <> 'APPROVED' OR pg_reference IS NOT NULL),
    KEY ix_payment_recovery (status, updated_at, id),
    FOREIGN KEY (order_id) REFERENCES orders(id)
) ENGINE=InnoDB;

CREATE TABLE outbox_events (
    event_id BINARY(16) PRIMARY KEY,
    payment_id BIGINT NOT NULL,
    event_type VARCHAR(64) NOT NULL,
    payload JSON NOT NULL,
    status VARCHAR(16) NOT NULL DEFAULT 'READY',
    attempts INT NOT NULL DEFAULT 0,
    available_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    lease_token BINARY(16),
    created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    published_at DATETIME(6),
    CHECK (status IN ('READY','SENDING','PUBLISHED','FAILED')),
    UNIQUE KEY uq_payment_event (payment_id, event_type),
    KEY ix_dispatch (status, available_at, event_id),
    FOREIGN KEY (payment_id) REFERENCES payments(id)
) ENGINE=InnoDB;

CREATE TABLE coupons (
    id BIGINT PRIMARY KEY AUTO_INCREMENT,
    order_id BIGINT NOT NULL UNIQUE,
    code VARBINARY(64) NOT NULL UNIQUE,
    issued_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    FOREIGN KEY (order_id) REFERENCES orders(id)
) ENGINE=InnoDB;

CREATE TABLE processed_events (
    consumer_name VARCHAR(80) NOT NULL,
    event_id BINARY(16) NOT NULL,
    processed_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    PRIMARY KEY (consumer_name, event_id)
) ENGINE=InnoDB;

ALTER TABLE orders
    DROP CONSTRAINT IF EXISTS orders_status_check;

ALTER TABLE orders
    ADD CONSTRAINT orders_status_check
        CHECK (status IN ('CREATED', 'PENDING_PAYMENT', 'CONFIRMED', 'CANCELLED', 'EXPIRED'));

ALTER TABLE orders
    ADD COLUMN payment_deadline_at TIMESTAMPTZ;

ALTER TABLE orders
    ADD CONSTRAINT orders_pending_payment_deadline_check
        CHECK (status <> 'PENDING_PAYMENT' OR payment_deadline_at IS NOT NULL);

CREATE INDEX idx_orders_pending_payment_deadline
    ON orders (payment_deadline_at, id)
    WHERE status = 'PENDING_PAYMENT';

CREATE TABLE payments (
    id                UUID PRIMARY KEY,
    order_id          UUID         NOT NULL,
    request_event_id  UUID         NOT NULL,
    amount_cents      BIGINT       NOT NULL CHECK (amount_cents > 0),
    currency          VARCHAR(3)   NOT NULL,
    status            VARCHAR(32)  NOT NULL CHECK (status IN ('PROCESSING', 'SUCCEEDED', 'DECLINED', 'REFUNDED')),
    gateway_reference VARCHAR(128),
    failure_reason    VARCHAR(255),
    refund_reference  VARCHAR(128),
    refunded_at       TIMESTAMPTZ,
    created_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    CONSTRAINT uk_payments_order_id UNIQUE (order_id),
    CONSTRAINT fk_payments_order_id FOREIGN KEY (order_id) REFERENCES orders (id) ON DELETE RESTRICT
);

CREATE TABLE payment_refunds (
    id               UUID PRIMARY KEY,
    order_id         UUID         NOT NULL,
    payment_id       UUID         NOT NULL,
    request_event_id UUID         NOT NULL,
    amount_cents     BIGINT       NOT NULL CHECK (amount_cents > 0),
    currency         VARCHAR(3)   NOT NULL,
    status           VARCHAR(32)  NOT NULL CHECK (status IN ('PROCESSING', 'REFUNDED')),
    reason           VARCHAR(255) NOT NULL,
    refund_reference VARCHAR(128),
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    refunded_at      TIMESTAMPTZ,
    CONSTRAINT uk_payment_refunds_order_id UNIQUE (order_id),
    CONSTRAINT fk_payment_refunds_order_id FOREIGN KEY (order_id) REFERENCES orders (id) ON DELETE RESTRICT,
    CONSTRAINT fk_payment_refunds_payment_id FOREIGN KEY (payment_id) REFERENCES payments (id) ON DELETE RESTRICT
);

CREATE TABLE saga_processed_events (
    event_id     UUID PRIMARY KEY,
    order_id     UUID        NOT NULL,
    event_type   VARCHAR(64) NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_saga_processed_events_order_id ON saga_processed_events (order_id);

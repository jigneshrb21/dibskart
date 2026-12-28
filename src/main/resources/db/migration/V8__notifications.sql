CREATE TABLE notifications (
    id           UUID PRIMARY KEY,
    event_id     UUID         NOT NULL,
    user_id      UUID         NOT NULL REFERENCES users (id) ON DELETE RESTRICT,
    order_id     UUID         NOT NULL REFERENCES orders (id) ON DELETE RESTRICT,
    type         VARCHAR(32)  NOT NULL
        CHECK (type IN ('ORDER_CONFIRMED', 'ORDER_CANCELLED', 'ORDER_EXPIRED', 'REFUND_COMPLETED')),
    title        VARCHAR(160) NOT NULL,
    message      VARCHAR(500) NOT NULL,
    is_read      BOOLEAN      NOT NULL DEFAULT FALSE,
    read_at      TIMESTAMPTZ,
    delivered_at TIMESTAMPTZ,
    occurred_at  TIMESTAMPTZ  NOT NULL,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    CONSTRAINT uk_notifications_event_id UNIQUE (event_id),
    CONSTRAINT chk_notifications_read_consistency
        CHECK ((is_read = FALSE AND read_at IS NULL) OR (is_read = TRUE AND read_at IS NOT NULL))
);

CREATE INDEX idx_notifications_user_created_id
    ON notifications (user_id, created_at DESC, id DESC);

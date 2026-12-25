CREATE TABLE outbox_events (
    id              UUID PRIMARY KEY,
    aggregate_type  VARCHAR(64)  NOT NULL,
    aggregate_id    UUID         NOT NULL,
    event_type      VARCHAR(64)  NOT NULL,
    payload         TEXT         NOT NULL,
    status          VARCHAR(24)  NOT NULL CHECK (status IN ('PENDING', 'PUBLISHED')),
    attempts        INTEGER      NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    locked_until    TIMESTAMPTZ,
    locked_by       VARCHAR(128),
    last_error      TEXT,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    published_at    TIMESTAMPTZ
);

CREATE INDEX idx_outbox_pending_poll
    ON outbox_events (next_attempt_at, created_at, id)
    WHERE status = 'PENDING';

CREATE INDEX idx_outbox_aggregate
    ON outbox_events (aggregate_type, aggregate_id);

CREATE TABLE order_activity (
    id          UUID PRIMARY KEY,
    event_id    UUID        NOT NULL,
    order_id    UUID        NOT NULL,
    product_id  UUID        NOT NULL,
    event_type  VARCHAR(64) NOT NULL,
    quantity    INTEGER     NOT NULL CHECK (quantity > 0),
    total_cents BIGINT      NOT NULL CHECK (total_cents > 0),
    currency    VARCHAR(3)  NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uk_order_activity_event_id UNIQUE (event_id)
);

CREATE INDEX idx_order_activity_order_id ON order_activity (order_id);

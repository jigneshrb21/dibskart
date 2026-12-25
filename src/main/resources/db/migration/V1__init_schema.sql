CREATE TABLE products (
    id          UUID PRIMARY KEY,
    sku         VARCHAR(64)  NOT NULL UNIQUE,
    name        VARCHAR(255) NOT NULL,
    description TEXT,
    price_cents BIGINT       NOT NULL CHECK (price_cents > 0),
    currency    VARCHAR(3)   NOT NULL,
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW()
);

CREATE TABLE inventory (
    product_id         UUID PRIMARY KEY REFERENCES products (id) ON DELETE RESTRICT,
    available_quantity INTEGER     NOT NULL CHECK (available_quantity >= 0),
    version            BIGINT      NOT NULL DEFAULT 0,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE orders (
    id                UUID PRIMARY KEY,
    product_id        UUID         NOT NULL REFERENCES products (id) ON DELETE RESTRICT,
    quantity          INTEGER      NOT NULL CHECK (quantity > 0),
    unit_price_cents  BIGINT       NOT NULL CHECK (unit_price_cents > 0),
    total_price_cents BIGINT       NOT NULL CHECK (total_price_cents > 0),
    currency          VARCHAR(3)   NOT NULL,
    status            VARCHAR(32)  NOT NULL CHECK (status IN ('CREATED', 'CONFIRMED', 'CANCELLED')),
    idempotency_key   VARCHAR(128) NOT NULL,
    request_hash      VARCHAR(64)  NOT NULL,
    created_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    CONSTRAINT uk_orders_idempotency_key UNIQUE (idempotency_key)
);

CREATE INDEX idx_orders_product_id ON orders (product_id);

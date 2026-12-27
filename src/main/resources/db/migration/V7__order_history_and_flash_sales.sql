CREATE EXTENSION IF NOT EXISTS btree_gist;

CREATE INDEX idx_orders_user_created_id
    ON orders (user_id, created_at DESC, id DESC);

CREATE TABLE flash_sales (
    id                UUID PRIMARY KEY,
    product_id        UUID        NOT NULL REFERENCES products (id) ON DELETE RESTRICT,
    sale_price_cents  BIGINT      NOT NULL CHECK (sale_price_cents > 0),
    currency          VARCHAR(3)  NOT NULL,
    starts_at         TIMESTAMPTZ NOT NULL,
    ends_at           TIMESTAMPTZ NOT NULL,
    sale_quantity     INTEGER     NOT NULL CHECK (sale_quantity > 0),
    reserved_quantity INTEGER     NOT NULL DEFAULT 0
        CHECK (reserved_quantity >= 0 AND reserved_quantity <= sale_quantity),
    per_user_limit    INTEGER     NOT NULL CHECK (per_user_limit > 0),
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_flash_sales_window CHECK (ends_at > starts_at),
    CONSTRAINT excl_flash_sales_no_overlap EXCLUDE USING gist (
        product_id WITH =,
        tstzrange(starts_at, ends_at, '[)') WITH &&
    )
);

CREATE INDEX idx_flash_sales_product_window ON flash_sales (product_id, starts_at, ends_at);
CREATE INDEX idx_flash_sales_ends_at ON flash_sales (ends_at, starts_at);

CREATE TABLE flash_sale_user_purchases (
    flash_sale_id     UUID        NOT NULL REFERENCES flash_sales (id) ON DELETE CASCADE,
    user_id           UUID        NOT NULL REFERENCES users (id) ON DELETE RESTRICT,
    reserved_quantity INTEGER     NOT NULL DEFAULT 0 CHECK (reserved_quantity >= 0),
    created_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (flash_sale_id, user_id)
);

ALTER TABLE order_items
    ADD COLUMN flash_sale_id UUID REFERENCES flash_sales (id) ON DELETE RESTRICT;

CREATE INDEX idx_order_items_flash_sale_id
    ON order_items (flash_sale_id)
    WHERE flash_sale_id IS NOT NULL;

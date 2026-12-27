CREATE TABLE carts (
    user_id    UUID PRIMARY KEY REFERENCES users (id) ON DELETE CASCADE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE cart_items (
    id         UUID PRIMARY KEY,
    user_id    UUID        NOT NULL REFERENCES carts (user_id) ON DELETE CASCADE,
    product_id UUID        NOT NULL REFERENCES products (id) ON DELETE RESTRICT,
    quantity   INTEGER     NOT NULL CHECK (quantity > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uk_cart_items_user_product UNIQUE (user_id, product_id)
);

CREATE INDEX idx_cart_items_user_id ON cart_items (user_id);

CREATE TABLE order_items (
    id               UUID PRIMARY KEY,
    order_id         UUID        NOT NULL REFERENCES orders (id) ON DELETE CASCADE,
    product_id       UUID        NOT NULL REFERENCES products (id) ON DELETE RESTRICT,
    quantity         INTEGER     NOT NULL CHECK (quantity > 0),
    unit_price_cents BIGINT      NOT NULL CHECK (unit_price_cents > 0),
    line_total_cents BIGINT      NOT NULL CHECK (line_total_cents > 0),
    currency         VARCHAR(3)  NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uk_order_items_order_product UNIQUE (order_id, product_id)
);

CREATE INDEX idx_order_items_order_id ON order_items (order_id);
CREATE INDEX idx_order_items_product_id ON order_items (product_id);

INSERT INTO order_items (
    id, order_id, product_id, quantity, unit_price_cents, line_total_cents, currency, created_at
)
SELECT
    gen_random_uuid(),
    id,
    product_id,
    quantity,
    unit_price_cents,
    total_price_cents,
    currency,
    created_at
FROM orders;

DO $$
DECLARE
    missing_count INTEGER;
BEGIN
    SELECT COUNT(*) INTO missing_count
    FROM orders o
    WHERE NOT EXISTS (
        SELECT 1 FROM order_items oi WHERE oi.order_id = o.id
    );
    IF missing_count > 0 THEN
        RAISE EXCEPTION 'Migration V6 failed: % order(s) missing in order_items', missing_count;
    END IF;
END $$;

ALTER TABLE orders
    ADD COLUMN total_quantity INTEGER;

UPDATE orders
SET total_quantity = quantity
WHERE total_quantity IS NULL;

ALTER TABLE orders
    ALTER COLUMN total_quantity SET NOT NULL;

ALTER TABLE orders
    ADD CONSTRAINT orders_total_quantity_check CHECK (total_quantity > 0);

ALTER TABLE orders
    DROP COLUMN product_id,
    DROP COLUMN quantity,
    DROP COLUMN unit_price_cents;

ALTER TABLE order_activity
    ALTER COLUMN product_id DROP NOT NULL;

CREATE TABLE order_activity_items (
    id               UUID PRIMARY KEY,
    activity_id      UUID        NOT NULL REFERENCES order_activity (id) ON DELETE CASCADE,
    order_id         UUID        NOT NULL,
    product_id       UUID        NOT NULL,
    quantity         INTEGER     NOT NULL CHECK (quantity > 0),
    unit_price_cents BIGINT      NOT NULL CHECK (unit_price_cents > 0),
    line_total_cents BIGINT      NOT NULL CHECK (line_total_cents > 0),
    currency         VARCHAR(3)  NOT NULL,
    occurred_at      TIMESTAMPTZ NOT NULL,
    CONSTRAINT uk_order_activity_items_activity_product UNIQUE (activity_id, product_id)
);

CREATE INDEX idx_order_activity_items_product_id ON order_activity_items (product_id);
CREATE INDEX idx_order_activity_items_order_id ON order_activity_items (order_id);

INSERT INTO order_activity_items (
    id, activity_id, order_id, product_id, quantity, unit_price_cents, line_total_cents, currency, occurred_at
)
SELECT
    gen_random_uuid(),
    oa.id,
    oa.order_id,
    oa.product_id,
    oa.quantity,
    COALESCE(oi.unit_price_cents, GREATEST(1, oa.total_cents / oa.quantity)),
    oa.total_cents,
    oa.currency,
    oa.occurred_at
FROM order_activity oa
LEFT JOIN order_items oi ON oi.order_id = oa.order_id AND oi.product_id = oa.product_id
WHERE oa.product_id IS NOT NULL;

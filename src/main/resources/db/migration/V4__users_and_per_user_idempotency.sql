CREATE TABLE users (
    id            UUID PRIMARY KEY,
    email         VARCHAR(255) NOT NULL,
    password_hash VARCHAR(255) NOT NULL,
    role          VARCHAR(32)  NOT NULL CHECK (role IN ('CUSTOMER', 'ADMIN')),
    created_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    CONSTRAINT uk_users_email UNIQUE (email)
);

ALTER TABLE orders
    ADD COLUMN user_id UUID REFERENCES users (id) ON DELETE RESTRICT;

ALTER TABLE orders
    DROP CONSTRAINT uk_orders_idempotency_key;

ALTER TABLE orders
    ADD CONSTRAINT uk_orders_user_id_idempotency_key UNIQUE (user_id, idempotency_key);

CREATE INDEX idx_orders_user_id ON orders (user_id);

CREATE OR REPLACE FUNCTION reject_null_order_user_id() RETURNS TRIGGER AS $$
BEGIN
    IF NEW.user_id IS NULL THEN
        RAISE EXCEPTION 'orders.user_id must not be NULL on insert';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_orders_require_user_id_on_insert
    BEFORE INSERT ON orders
    FOR EACH ROW
    EXECUTE FUNCTION reject_null_order_user_id();

CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE INDEX idx_products_name_trgm
    ON products USING GIN (LOWER(name) gin_trgm_ops);

CREATE INDEX idx_products_price_cents_id
    ON products (price_cents, id);

CREATE INDEX idx_products_created_at_id
    ON products (created_at DESC, id);

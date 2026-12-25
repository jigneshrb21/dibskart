# Dibskart (Phase 1 & Phase 2)

Flash-sale order and inventory backend built as a Java 21 / Spring Boot modular monolith backed by PostgreSQL, Flyway, and Apache Kafka (KRaft).

## Architecture

- **Modules**:
  - `com.dibskart.product` — Product creation and lookup (`ProductLookupService`).
  - `com.dibskart.inventory` — Stock addition and atomic conditional PostgreSQL stock deduction (`InventoryService`).
  - `com.dibskart.order` — Order placement, retrieval, idempotency enforcement (`uk_orders_idempotency_key`), explicit `OrderStatus` state machine (`CREATED -> CONFIRMED | CANCELLED`), and transactional outbox enqueueing.
  - `com.dibskart.outbox` — Transactional outbox (`outbox_events`), multi-instance safe lease claiming (`FOR UPDATE SKIP LOCKED` + `locked_by` ownership fencing), idempotent `acks=all` Kafka publishing to `orders.events`, and explicit equal-partition creation of `orders.events` and `orders.events.DLT`.
  - `com.dibskart.activity` — Kafka consumer recording idempotent order activity (`order_activity` with `ON CONFLICT (event_id) DO NOTHING`), routing malformed/invalid messages straight to `orders.events.DLT` and retrying transient/database errors with exponential backoff.
  - `com.dibskart.common` — Consistent `ApiError` JSON responses via `@RestControllerAdvice` and shared `OrderConfirmedEvent` contract.
- **Concurrency & Atomicity**:
  - Order creation and inventory deduction run inside the same database transaction.
  - `orders` insert is flushed first so PostgreSQL's unique constraint `uk_orders_idempotency_key` serializes concurrent retries with the same `Idempotency-Key` before touching inventory.
  - Stock deduction uses an atomic conditional `UPDATE inventory SET available_quantity = available_quantity - :quantity ... WHERE product_id = :productId AND available_quantity >= :quantity` to prevent overselling.

## APIs

- `POST /api/v1/products` — Create a product (`sku`, `name`, `description`, `priceCents`, `currency`).
- `POST /api/v1/inventory/{productId}/stock` — Add stock (`1..1,000,000` per request, guarded against integer overflow).
- `POST /api/v1/orders` — Place an order (`1..1,000` units per request). Requires `Idempotency-Key` header. Returns `201 Created` for new orders and `200 OK` on idempotent replay.
- `GET /api/v1/orders/{orderId}` — Fetch order details.

## Known Phase 1 Limitations

1. **Add stock is not idempotent**: `POST /api/v1/inventory/{productId}/stock` does not take an `Idempotency-Key`; retrying a stock addition request adds the quantity again.
2. **Failed orders do not save their idempotency key**: When an order placement fails (for example, due to `INSUFFICIENT_STOCK` or validation errors), the database transaction rolls back and the `Idempotency-Key` is not persisted, so retrying later with the same key will re-attempt order creation.

## Local Setup

1. Copy `.env.example` to `.env` and fill in local credentials:
   ```bash
   cp .env.example .env
   ```
2. Start PostgreSQL (`postgres:16.6-alpine`) and Kafka KRaft (`apache/kafka:3.8.1`):
   ```bash
   docker compose --env-file .env up -d
   ```
3. Run the application with environment variables loaded from `.env` (or export `SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`, `SPRING_DATASOURCE_PASSWORD`, `KAFKA_BOOTSTRAP_SERVERS`):
   ```bash
   mvn spring-boot:run
   ```

## Tests

Run all unit and Testcontainers (`postgres:16.6-alpine` + `apache/kafka:3.8.1`) integration tests:

```bash
mvn test
```

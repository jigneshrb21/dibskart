# Dibskart (Phase 1, Phase 2 & Phase 3)

Flash-sale order and inventory backend built as a Java 21 / Spring Boot modular monolith backed by PostgreSQL, Flyway, and Apache Kafka (KRaft).

## Architecture

- **Modules**:
  - `com.dibskart.product` — Product creation and lookup (`ProductLookupService`).
  - `com.dibskart.inventory` — Stock addition, atomic conditional PostgreSQL stock deduction, and compensating stock release (`InventoryService`).
  - `com.dibskart.order` — Order placement, retrieval, idempotency enforcement (`uk_orders_idempotency_key`), `OrderStatus` state machine (`PENDING_PAYMENT -> CONFIRMED | CANCELLED | EXPIRED`), `OrderSagaService` (conditional transitions with PostgreSQL clock deadline enforcement), and `OrderExpiryScheduler`.
  - `com.dibskart.payment` — Simulated payment processor consuming `payments.requests` (`PaymentRequested`, `PaymentRefundRequested`), calling `PaymentGateway` (`FakePaymentGateway`) outside any database transaction with idempotency keys, saving `payments` / `payment_refunds`, publishing `PaymentSucceeded` / `PaymentFailed` via the outbox, and running `PaymentRecoveryScheduler` to recover stale `PROCESSING` payments and refunds.
  - `com.dibskart.outbox` — Transactional outbox (`outbox_events`), multi-instance safe lease claiming (`FOR UPDATE SKIP LOCKED` + `locked_by` ownership fencing), and event-type topic routing (`payments.requests`, `payments.results`, and `orders.events` exclusively for `OrderConfirmed`).
  - `com.dibskart.activity` — Kafka consumer recording idempotent order activity (`order_activity` with `ON CONFLICT (event_id) DO NOTHING`), routing malformed/invalid messages straight to the matching `.DLT` topic and retrying transient/database errors with exponential backoff.
  - `com.dibskart.common` — Consistent `ApiError` JSON responses via `@RestControllerAdvice` and shared event contracts.
- **Concurrency & Saga Guarantees**:
  - Order creation (`PENDING_PAYMENT` with PostgreSQL `NOW()` deadline), inventory deduction, and `PaymentRequested` outbox enqueueing execute in a single database transaction.
  - `PaymentGateway` calls never run inside a database transaction; redelivered events finding `PROCESSING` call the gateway again with the same idempotency key (`orderId`), returning the original outcome without charging or refunding twice.
  - `PaymentRecoveryScheduler` polls PostgreSQL (`NOW() - updated_at >= processing-recovery-age-ms`, validated to exceed the Kafka consumer retry window) for payments and refunds still left in `PROCESSING`, re-queries the gateway outside a transaction using the original idempotency key, and saves the result through the standard transactional persistence path.
  - Order status changes use conditional updates (`WHERE status = 'PENDING_PAYMENT'`, plus `payment_deadline_at > NOW()` for confirmation) so stock is released at most once and late payment successes after expiry trigger a refund instead of reviving the order.
  - **Operational Note (DLT Handling)**: Any payment result (`PaymentSucceeded` / `PaymentFailed`) routed to `payments.results.DLT` requires manual refund review, because a charged payment whose result event failed saga processing will not automatically confirm the order or trigger a compensating refund.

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

# Dibskart (Phase 1, Phase 2, Phase 3, Phase 4, Phase 5A, Phase 5B, Phase 5C, Phase 6A, Phase 6B & Phase 7)

Flash-sale order and inventory backend built as a Java 21 / Spring Boot modular monolith backed by PostgreSQL, Flyway, Apache Kafka (KRaft), Redis, Prometheus, and Grafana.

## Architecture

- **Modules**:
  - `com.dibskart.auth` — User registration (`CUSTOMER` only), BCrypt password hashing, short-lived HS256 JWT issuance, Spring Security OAuth2 Resource Server JWT validation (`signature`, `iss`, required `exp`), stateless `ApiError` responses for `401`/`403`, and startup `ADMIN` seeding from environment variables.
  - `com.dibskart.product` — Product creation (`ADMIN` only), paginated/filtered product queries (with literal `%`/`_` escaping), and `ProductLookupService`.
  - `com.dibskart.inventory` — Stock addition (`ADMIN` only), atomic conditional PostgreSQL stock deduction, compensating stock release, and batch `inStock` lookup (`InventoryService`).
  - `com.dibskart.catalog` — Public product browsing and search (`GET /api/v1/products`, `GET /api/v1/products/{id}`) composing `product` and `inventory` without circular dependencies, with short-TTL (`10s`) versioned Redis caching for un-filtered browse pages (`0..9`) and existing product details, post-commit cache invalidation (`AFTER_COMMIT`) when admins create products or add stock, and fail-open fallback to PostgreSQL when Redis is unavailable. Orders and checkout never read from this cache.
  - `com.dibskart.ratelimit` — Atomic Redis Lua fixed-window rate limiting returning `429 Too Many Requests` (`RATE_LIMIT_EXCEEDED` `ApiError`) with `Retry-After` (longest wait among full buckets): per client IP on registration (`5/60s`), per client IP (`10/60s`) and normalized email (`5/60s`) on login, and per authenticated user on `POST /api/v1/orders` and `POST /api/v1/cart/checkout` (`10/60s`). `X-Forwarded-For` is ignored unless `dibskart.rate-limit.trust-forwarded-for=true`. If Redis is unavailable, requests fail open cleanly with a warning log and short `300ms` timeouts.
  - `com.dibskart.cart` — Per-user shopping cart (`carts`, `cart_items`, no stock reservation, live server pricing at view/checkout, row-level `FOR UPDATE` locking on all mutations and checkout, and atomic cart clearing on checkout).
  - `com.dibskart.flashsale` — Time-windowed flash sales (`flash_sales`, `flash_sale_user_purchases`) judged by PostgreSQL `NOW()`, PostgreSQL `btree_gist` non-overlapping window constraint per product, cap on normal inventory (rejects with `409 FLASH_SALE_SOLD_OUT` when exhausted rather than falling back to regular price), and per-user quantity limits enforced on both first insert and subsequent updates.
  - `com.dibskart.order` — Authenticated multi-item order placement (`orders`, `order_items`) scoped to the JWT subject (`user_id`), paginated newest-first order history (`GET /api/v1/orders`, no N+1 queries), global lock ordering (`carts -> orders -> flash_sales -> flash_sale_user_purchases -> inventory`), per-user idempotency (`uk_orders_user_id_idempotency_key`), owner-scoped order lookup (`404` for other users' orders), `OrderPaymentEligibilityService` for the payment module, `OrderSagaService` releasing inventory, sale quantity, and user allowance at most once, and `OrderExpiryScheduler`.
  - `com.dibskart.payment` — Simulated payment processor consuming `payments.requests` (`PaymentRequested`, `PaymentRefundRequested`), verifying via `OrderPaymentEligibilityService` before starting a new charge (never charging if the order is no longer `PENDING_PAYMENT` or past its deadline, while still retrying already-`PROCESSING` payments with the same key), calling `PaymentGateway` (`FakePaymentGateway`) outside any database transaction, saving `payments` / `payment_refunds`, publishing `PaymentSucceeded` / `PaymentFailed` via the outbox, and running `PaymentRecoveryScheduler` to recover stale `PROCESSING` payments and refunds.
  - `com.dibskart.outbox` — Transactional outbox (`outbox_events`), multi-instance safe lease claiming (`FOR UPDATE SKIP LOCKED` + `locked_by` ownership fencing), and event-type topic routing (`payments.requests`, `payments.results`, `notifications`, and `orders.events` exclusively for `OrderConfirmed`).
  - `com.dibskart.notification` — Order notification module (`notifications`) consuming `OrderNotificationRequested` from `notifications` (`dibskart-notifications` consumer group, DLT `notifications.DLT`). Persists one row per `event_id` first (`ON CONFLICT (event_id) DO NOTHING`), then invokes `NotificationSender` outside any database transaction with the `eventId` and records `delivered_at` afterwards. On redelivery, sends only if `delivered_at IS NULL`; delivery failures retry (and route to `notifications.DLT` without mutating orders, payments, or stock, keeping the notification row visible with `delivered_at = NULL`). Delivery is **at-least-once**: a crash right after sending and before saving `delivered_at` can send twice for the same `eventId`. Ownerless orders (`user_id IS NULL`) emit no notifications.
  - `com.dibskart.activity` — Kafka consumer recording idempotent order activity (`order_activity` and `order_activity_items` with `ON CONFLICT DO NOTHING`), routing malformed/invalid messages straight to the matching `.DLT` topic and retrying transient/database errors with exponential backoff.
  - `com.dibskart.metrics` — Micrometer/Prometheus observability (`DibskartMetrics`, `BusinessMetricsListener`, `OutboxMetricsCollector`, `KafkaLagMetricsCollector`). Business counters increment only `AFTER_COMMIT` and are pre-registered at zero at startup. Gauges for unpublished outbox rows (including claimed and retrying rows) and Kafka consumer lag refresh on scheduled background polls (never on scrape/request); failed polls publish `NaN` and expose `dibskart_metrics_last_success_timestamp_seconds` so staleness is alerted. All labels are strictly low-cardinality (no user IDs, order IDs, emails, or raw URLs).
  - `com.dibskart.common` — Consistent `ApiError` JSON responses via `@RestControllerAdvice`, shared event contracts, and fail-fast Lettuce Redis client configuration.
- **Concurrency & Saga Guarantees**:
  - Order creation (`PENDING_PAYMENT` with PostgreSQL `NOW()` deadline), inventory deduction, and `PaymentRequested` outbox enqueueing execute in a single database transaction.
  - `PaymentGateway` calls never run inside a database transaction; redelivered events finding `PROCESSING` call the gateway again with the same idempotency key (`orderId`), returning the original outcome without charging or refunding twice.
  - `PaymentRecoveryScheduler` polls PostgreSQL (`NOW() - updated_at >= processing-recovery-age-ms`, validated to exceed the Kafka consumer retry window) for payments and refunds still left in `PROCESSING`, re-queries the gateway outside a transaction using the original idempotency key, and saves the result through the standard transactional persistence path.
  - Order status changes use conditional updates (`WHERE status = 'PENDING_PAYMENT'`, plus `payment_deadline_at > NOW()` for confirmation) so stock is released at most once and late payment successes after expiry trigger a refund instead of reviving the order.
  - **Operational Note (DLT Handling)**: Any payment result (`PaymentSucceeded` / `PaymentFailed`) routed to `payments.results.DLT` requires manual refund review, because a charged payment whose result event failed saga processing will not automatically confirm the order or trigger a compensating refund.

## APIs

- `POST /api/v1/auth/register` — Public customer registration (`email`, `password` 8 chars..72 UTF-8 bytes). Always creates `CUSTOMER`. Rate-limited per client IP (`5` requests / `60s` by default).
- `POST /api/v1/auth/login` — Public login (`email`, `password`). Returns a short-lived Bearer JWT. Rate-limited per client IP (`10` / `60s`) and per email (`5` / `60s`). Note: repeated login attempts for one email can block that email's owner for up to `60s`; limits are configurable via `dibskart.rate-limit.*` and must be raised or turned off for load tests.
- `GET /api/v1/products` — Public paginated product search and browsing (`q`, `minPrice`, `maxPrice`, `page`, `size` default `20` / max `100`, `sort` in `{createdAt, updatedAt, priceCents, name}` with `id` tie-breaker). Maximum deep-paging offset is `page * size <= 10,000` (returns `400` beyond it). Exposes `inStock` boolean without exact stock counts.
- `GET /api/v1/products/{id}` — Public single-product lookup with `inStock` boolean (`404` if unknown).
- `POST /api/v1/products` — Create a product (`ADMIN` role required).
- `POST /api/v1/inventory/{productId}/stock` — Add stock (`ADMIN` role required; `1..1,000,000` per request, guarded against integer overflow).
- `GET /api/v1/cart` — View the authenticated user's cart with live server prices (including active flash sales) and `inStock` flags.
- `PUT /api/v1/cart/items/{productId}` — Set item quantity (`1..1,000`; max `50` distinct items; same currency required).
- `DELETE /api/v1/cart/items/{productId}` — Remove an item from the cart.
- `DELETE /api/v1/cart` — Clear the cart.
- `POST /api/v1/cart/checkout` — Create one order from the cart and clear it atomically (requires `Idempotency-Key`; returns `201` on creation or `200` on replay). The price is fixed at checkout using PostgreSQL `NOW()`, even if the cart previously showed a sale price that has since ended (while idempotent retries of an already-placed order return the saved checkout price).
- `POST /api/v1/flash-sales` — Create a flash sale for a product (`ADMIN` role required; requires `salePriceCents` strictly below normal price, future `endsAt > startsAt`, `saleQuantity >= 1`, `perUserLimit >= 1`, non-overlapping window for the product).
- `GET /api/v1/flash-sales` — Public paginated list of active and upcoming flash sales ordered by `startsAt ASC, id ASC` (`page`, `size` default `20` / max `100`, max offset `10,000`).
- `POST /api/v1/orders` — Place a multi-item order for the authenticated JWT user (`items`: `1..50` distinct items, `1..1,000` units each, single currency). Requires `Idempotency-Key` header (unique per user). Returns `201 Created` for new orders and `200 OK` on idempotent replay. Uses the active flash-sale price and limits if active at checkout.
- `GET /api/v1/orders` — List the authenticated JWT user's order history, newest first (`createdAt DESC, id DESC`), paginated (`page`, `size` default `20` / max `100`, max offset `10,000`).
- `GET /api/v1/orders/{orderId}` — Fetch order details belonging to the authenticated JWT user (`404` if missing or owned by another user).
- `GET /api/v1/notifications` — List the authenticated JWT user's order notifications (`ORDER_CONFIRMED`, `ORDER_CANCELLED`, `ORDER_EXPIRED`, `REFUND_COMPLETED`), newest first (`createdAt DESC, id DESC`), paginated (`page`, `size` default `20` / max `100`, max offset `10,000`).
- `POST /api/v1/notifications/{notificationId}/read` — Mark a notification owned by the authenticated JWT user as read (`404` if missing or owned by another user).

## Local Setup

1. Copy `.env.example` to `.env` and fill in local credentials, a strong `JWT_SECRET` (at least 32 bytes), and `BOOTSTRAP_ADMIN_PASSWORD`:
   ```bash
   cp .env.example .env
   ```
   Required security environment variables (no defaults in code):
   - `JWT_SECRET` — HS256 signing key (at least 32 UTF-8 bytes).
   - `JWT_EXPIRATION_SECONDS` — Access token lifetime in seconds (e.g. `900`).
   - `BOOTSTRAP_ADMIN_EMAIL` — Email for the initial `ADMIN` account.
   - `BOOTSTRAP_ADMIN_PASSWORD` — Password for the initial `ADMIN` account (8 chars..72 UTF-8 bytes).
   - `REDIS_HOST` / `REDIS_PORT` — Redis host and port (default `localhost:6379`).
   - `MANAGEMENT_PORT` — Separate Actuator management port (default `9091`).
   - `PROMETHEUS_PORT` / `GRAFANA_PORT` — Prometheus (`9090`) and Grafana (`3000`) ports, bound to `127.0.0.1` in Docker Compose.
   - `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` — Grafana admin credentials (no default password in repo).
2. Start PostgreSQL (`postgres:16.6-alpine`), Kafka KRaft (`apache/kafka:3.8.1`), Redis (`redis:7.4-alpine`), Prometheus (`prom/prometheus:v3.2.1`), and Grafana (`grafana/grafana:11.5.2`):
   ```bash
   docker compose --env-file .env up -d
   ```
   - Management endpoints (on `http://localhost:9091`): `/actuator/health` (`show-details: never`; Redis down does **not** report `DOWN`) and `/actuator/prometheus`. Nothing from Actuator is exposed on the public API port (`8080`). **Security Warning: the management port exposes operational metrics without authentication and must never be exposed publicly.**
   - Prometheus UI: `http://127.0.0.1:9090` (alert rules provisioned from `observability/prometheus/alerts.yml`: app down, HTTP 5xx error rate, outbox age, Kafka lag, dead-letter messages, and stale metrics collectors).
   - Grafana UI: `http://127.0.0.1:3000` (Prometheus data source and **Dibskart Overview** dashboard provisioned from `observability/grafana/`).
3. Run the application with environment variables loaded from `.env`:
   ```bash
   mvn spring-boot:run
   ```

## Example Requests

Register a customer:
```bash
curl -s -X POST http://localhost:8080/api/v1/auth/register \
  -H "Content-Type: application/json" \
  -d '{"email":"alice@example.com","password":"StrongPassword123!"}'
```

Log in as customer (or bootstrap admin) to get a Bearer JWT:
```bash
TOKEN=$(curl -s -X POST http://localhost:8080/api/v1/auth/login \
  -H "Content-Type: application/json" \
  -d '{"email":"alice@example.com","password":"StrongPassword123!"}' | jq -r .accessToken)
```

Browse and search products publicly:
```bash
curl -s "http://localhost:8080/api/v1/products?q=Phone&minPrice=1000&maxPrice=50000&page=0&size=20&sort=priceCents,asc"
```

Add an item to the cart and check out:
```bash
curl -s -X PUT http://localhost:8080/api/v1/cart/items/<product-uuid> \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"quantity":2}'

curl -s -X POST http://localhost:8080/api/v1/cart/checkout \
  -H "Authorization: Bearer $TOKEN" \
  -H "Idempotency-Key: cart-checkout-1"
```

Place a direct multi-item order with the customer JWT:
```bash
curl -s -X POST http://localhost:8080/api/v1/orders \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: checkout-1" \
  -d '{"items":[{"productId":"<product-uuid-1>","quantity":2},{"productId":"<product-uuid-2>","quantity":1}]}'
```

List the customer's order history (newest first):
```bash
curl -s "http://localhost:8080/api/v1/orders?page=0&size=20" \
  -H "Authorization: Bearer $TOKEN"
```

List and mark the customer's notifications as read:
```bash
curl -s "http://localhost:8080/api/v1/notifications?page=0&size=20" \
  -H "Authorization: Bearer $TOKEN"

curl -s -X POST http://localhost:8080/api/v1/notifications/<notification-uuid>/read \
  -H "Authorization: Bearer $TOKEN"
```

Create a flash sale (ADMIN JWT) and list active/upcoming sales (public):
```bash
curl -s -X POST http://localhost:8080/api/v1/flash-sales \
  -H "Authorization: Bearer $ADMIN_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"productId":"<product-uuid-1>","salePriceCents":1500,"startsAt":"2026-12-27T19:00:00Z","endsAt":"2026-12-27T20:00:00Z","saleQuantity":50,"perUserLimit":2}'

curl -s "http://localhost:8080/api/v1/flash-sales?page=0&size=20"
```

## Tests

Run all unit and Testcontainers (`postgres:16.6-alpine`, `apache/kafka:3.8.1`, `redis:7.4-alpine`) integration tests:

```bash
mvn test
```

# Dibskart Phase 8 Load, Stress, Soak, and Failure Test Results

Branch: `phase-8-load-tests` (base: `9403b5d`, Step 1 commit: `62c99c9 Reuse Kafka AdminClient in KafkaLagMetricsCollector`)  
Date: 2026-12-28

> **Important Caveats**
> - **Single shared machine:** k6 (in Docker), the Spring Boot JVM, PostgreSQL, Kafka, Redis, Prometheus, and Grafana all shared one laptop host. Throughput and tail latency numbers are limited by local CPU, memory, and Docker Desktop WSL2 loopback networking.
> - **Java runtime vs. target mismatch:** The load-test app ran on **JDK `25.0.4`** (`C:\Program Files\Java\jdk-25.0.4\bin\java.exe`), although `pom.xml` targets **Java `21`** (`<java.version>21</java.version>`, `<maven.compiler.release>21</maven.compiler.release>`). GC, JIT, and runtime behavior on JDK 21 may differ.
> - **`FakePaymentGateway`:** Always approves charges and stores every result in an in-memory map (unchanged per plan). Soak heap growth may reflect that in-memory map, and **declined payments** (and refunds caused by declines) were not load tested. Late-success refunds for orders that expired before payment confirmation *were* exercised (`514` refunds completed with `0` violations).
> - **No application tuning after Step 1:** Apart from the approved Step 1 fix (`62c99c9`), no application code or default configuration was changed during Phase 8. Past test results below have not been rewritten.

---

## Environment & Machine Specs

| Component | Value |
| --- | --- |
| CPU | `AMD Ryzen 7 7735U with Radeon Graphics` (8 cores / 16 logical processors) |
| OS | `Microsoft Windows 11 Home Single Language 10.0.26300 (Build 26300)` |
| Host RAM | `15.21 GB` total (`2.81 GB` free at pre-run snapshot) |
| Docker | Client `29.9.2` / Server `29.9.2` (`16` CPUs, `7908225024` bytes / ~`7.36 GiB` VM memory) |
| Java runtime | `C:\Program Files\Java\jdk-25.0.4\bin\java.exe` (**JDK `25.0.4`**; launched directly to bypass Oracle `javapath` shim) |
| Java compile target | **Java `21`** (`pom.xml`: `<java.version>21</java.version>`, `<maven.compiler.release>21</maven.compiler.release>`) |
| k6 | `grafana/k6:0.56.0` (`v0.56.0 (commit/50afb99947, go1.23.4, linux/amd64)`) |
| PostgreSQL | `postgres:16.6-alpine` (`dibskart-load-postgres`, `127.0.0.1:15432`) |
| Kafka | `apache/kafka:3.8.1` (`dibskart-load-kafka`, `127.0.0.1:19092` external / `127.0.0.1:29092` internal) |
| Redis | `redis:7.4-alpine` (`dibskart-load-redis`, `127.0.0.1:16379`) |
| Prometheus | `prom/prometheus:v3.2.1` (`dibskart-load-prometheus`, `127.0.0.1:19090`) |
| Grafana | `grafana/grafana:11.5.2` (`dibskart-load-grafana`, `127.0.0.1:13000`, provisioned with repo dashboard) |
| App Ports | API `18080`, Management `19091` (isolated from normal `8080`/`9091`) |

### Safety & Isolation Verification
- Compose project `dibskart-load` uses dedicated containers, ports (`15432/19092/16379/19090/13000`), and volumes (`dibskart_load_*`). No normal `dibskart-*` containers were running or touched.
- `load-tests/scripts/lib/guard.ps1` aborts if any DB URL, Kafka bootstrap, Redis/API/mgmt/Prometheus/Grafana port, compose project, or container name points at normal defaults.
- `load-tests/start-load-app.ps1` sets `DIBSKART_RATELIMIT_ENABLED` explicitly and verifies live with 7 nonexistent-email login probes (`401`×7 with `0`×`429` when OFF; `401`×5 + `429`×2 when ON in Scenario 10).
- `start-load-app.ps1` resolves the real `jdk-25.0.4\bin\java.exe` PID, asserts it matches Spring Boot's logged PID, and verifies active TCP connections only to `15432`, `19092`, and `16379`. `stop-load-app.ps1` verifies both process name and JAR command line before stopping only that PID (confirmed other `java.exe` processes `16428, 14172` remained untouched).
- `verify-drain.ps1` and `verify-integrity.ps1` fail loudly on any non-zero exit code, Docker error, or unreadable output (never treating errors as `0`). Proven with wrong container name `dibskart-load-wrong-pg` (guard `SAFETY ABORT`) and `dibskart-load-nonexistent` against `verify-helpers.ps1` (`Error response from daemon: No such container: dibskart-load-nonexistent`).
- **Secrets audit:** All hardcoded fallback passwords/JWT secrets in `run-scenarios.ps1`, `run-failures.ps1`, and `run-soak.ps1` were removed and replaced with required environment-variable checks (`LOAD_POSTGRES_PASSWORD`, `LOAD_GRAFANA_ADMIN_PASSWORD`, `LOAD_JWT_SECRET`, `LOAD_ADMIN_PASSWORD`, `LOAD_CUSTOMER_PASSWORD`). Dummy wrong-password probe literals in `start-load-app.ps1` and `10-rate-limit-check.js` were replaced with runtime-generated random values. No passwords, secrets, or tokens remain in files to be committed.
- **Step 1 log fix verified:** `AdminClientConfig values:` appeared **2 times total** across the app run (`1` on `main` for Spring `KafkaAdmin`, unregistered at startup; `1` on `scheduling-1` for `KafkaLagMetricsCollector`, reused thereafter).
- Prior Step 1 verification: 3 consecutive full `mvn -B test` runs passed (`120` tests, `0` failures, `0` errors, `0` skipped each).

---

## Approved Plan vs. Actual Script Thresholds (Audit)

**Threshold audit:**
Scripts for scenarios 02-10 used thresholds that differ from the approved plan, written before those scenarios ran.

| # | Scenario | Approved Plan Thresholds | Actual Script Thresholds | Difference | Result vs. Approved Plan |
| --- | --- | --- | --- | --- | --- |
| 1 | `01-smoke.js` | `http_req_failed < 0.5%`, `p95 < 300ms`, `p99 < 750ms`, `checks > 99.9%` | `http_req_failed < 0.5%`, `p95 < 300ms`, `p99 < 750ms`, `checks > 99.9%` | None | **PASS** |
| 2 | `02-cached-reads.js` | `http_req_failed < 1%`, **`p95 < 50ms`**, **`p99 < 150ms`** | `http_req_failed < 1%`, **`p95 < 100ms`**, **`p99 < 250ms`**, `checks > 99%` | **Looser** (`p95`: `50→100ms`, `p99`: `150→250ms`); added `checks > 99%` | **FAIL** (`p95=629.976104ms`, `p99=1028.843928ms`) |
| 3 | `03-uncached-search.js` | Ramping arrival rate; `http_req_failed < 1%`, **`p95 < 250ms`**, `p99 < 750ms` | Ramping VUs (`0→20→50→0`); `http_req_failed < 1%`, **`p95 < 300ms`**, `p99 < 750ms`, `checks > 99%` | **Looser** `p95` (`250→300ms`); VUs instead of arrival rate; added `checks > 99%` | **PASS** (`p95=15.236074ms`, `p99=21.086995ms`) |
| 4 | `04-full-order-flow.js` | Includes `GET /api/v1/notifications`; `http_req_failed < 1%`, checkout `p95 < 500ms`, **`p99 < 1500ms`**, confirm **`p95 < 5000ms`** | Omitted `GET /api/v1/notifications`; `http_req_failed < 1%`, checkout `p95 < 500ms`, **`p99 < 1200ms`**, confirm **`p95 < 15000ms`**, `p99 < 30000ms`, `checks > 99%` | **Stricter** checkout `p99` (`1500→1200ms`); **looser** confirm `p95` (`5000→15000ms`); added confirm `p99` & `checks > 99%`; omitted notifications GET | **PASS** (checkout `p95=51.982560ms`, `p99=81.697421ms`, confirm `p95=2066ms`; notifications GET not run in this script) |
| 5 | `05-flash-sale.js` | `5xx == 0` (`201`/`409` expected), `p95 < 2000ms`, `p99 < 5000ms` | `http_req_failed < 1%` (`201`/`409` expected), `p95 < 2000ms`, `p99 < 5000ms`, `checks > 99%` | `http_req_failed < 1%` instead of exact `5xx == 0`; added `checks > 99%` | **FAIL** (`75` `500`s on `/orders` + `1` on `/auth/login`; `p95=59995.456737ms`, `p99=59995.896336ms`) |
| 6 | `06-idempotency-duplicates.js` | `5xx == 0`, same `orderId`, `p95 < 500ms`, **`p99 < 1500ms`** | `http_req_failed < 1%`, `p95 < 500ms`, **`p99 < 1200ms`**, `checks > 99%` | **Stricter** `p99` (`1500→1200ms`); `http_req_failed < 1%` instead of `5xx == 0`; added `checks > 99%` | **PASS** (`0` `5xx`, `50/50` matched, `p95=266.781951ms`, `p99=306.804974ms`) |
| 7 | `07-stress-spike.js` | Stress records breaking point; Spike **`20→400→20 VUs`** with post-spike recovery (`http_req_failed < 1%`, `p95 < 500ms`) | Stress `0→300→0 VUs`; Spike **`0→350→0 VUs`**; combined `http_req_failed < 5%`, `p95 < 1500ms`, `p99 < 3000ms`, `checks > 95%` | Lower spike peak (`400→350 VUs`); **missing separate post-spike recovery threshold**; combined thresholds used instead | **PARTIAL / NOT FULLY MEASURED** (script thresholds passed; post-spike recovery not measured separately; initial `180s` drain failed with `7,941` rows) |
| 8 | `08-soak.js` | `http_req_failed < 1%`, **`p95 < 400ms`**, **`p99 < 1000ms`**, no continuous heap/lag growth | `http_req_failed < 1%`, **`p95 < 500ms`**, **`p99 < 1200ms`**, `checks > 99%` | **Looser** (`p95`: `400→500ms`, `p99`: `1000→1200ms`); added `checks > 99%` | **PASS** (`p95=34.467704ms`, `p99=47.665545ms`, `fail=0.001421%`, heap sawtooth `59.5–127.3 MiB`) |
| 9 | `09-failures-under-load.js` | **(a)** Redis down keeps `/actuator/health` `UP` & catalog serving; **(b)** Kafka buffers & drains; **(c)** app restart recovers cleanly | **(a)** `catalog_list`/`catalog_detail` `fail < 1%`, `checks > 99%`; **(b)** `cart_checkout` `fail < 2%`, `checks > 98%`; **(c)** `p95 < 2000ms` | Did not probe `/actuator/health` during Redis outage; numeric tolerances added for (a)/(b)/(c) | **PASS** for catalog/checkout/drain/integrity; `/actuator/health` during Redis outage not probed in script |
| 10 | `10-rate-limit-check.js` | `DIBSKART_RATELIMIT_ENABLED=true` (updated in approved change #2 from `DIBSKART_RATE_LIMIT_ENABLED`), returns `429 RATE_LIMIT_EXCEEDED` with valid `Retry-After`, `5xx == 0` | `checks == 1` (`429` + `Retry-After >= 1` for login, register, order; `401`/`201`/`429` expected) | Did not explicitly assert error code string `"RATE_LIMIT_EXCEEDED"` or separate `5xx == 0` threshold (covered implicitly by expected statuses) | **PASS** (`8/8` checks, `0` unexpected) |

---

## Exact Commands Used

```powershell
# Smoke gate (requires LOAD_POSTGRES_PASSWORD, LOAD_GRAFANA_ADMIN_PASSWORD, LOAD_JWT_SECRET, LOAD_ADMIN_PASSWORD, LOAD_CUSTOMER_PASSWORD in env)
powershell -ExecutionPolicy Bypass -File load-tests/start-load-app.ps1 -RateLimitEnabled "false"
powershell -ExecutionPolicy Bypass -File load-tests/seed.ps1 -ProductCount 20 -ProductInitialStock 100000 -FlashSaleStock 500 -FlashSaleCap 200 -FlashSalePerUserLimit 2 -CustomerCount 20
docker run --rm --add-host host.docker.internal:host-gateway `
  -v "C:\dev\dibskart\load-tests\scripts:/scripts:ro" -v "C:\dev\dibskart\load-tests\results:/data" `
  -e "API_BASE=http://host.docker.internal:18080" -e "MGMT_BASE=http://host.docker.internal:19091" `
  -e "LOAD_CUSTOMER_PASSWORD=$env:LOAD_CUSTOMER_PASSWORD" `
  grafana/k6:0.56.0 run --summary-export=/data/01-smoke-summary.json /scripts/01-smoke.js

# Scenarios 2-7 (note: scenario 07 backlog required an additional 115.4s drain past the initial 180s window)
powershell -ExecutionPolicy Bypass -File load-tests/run-scenarios.ps1

# Scenario 10 (rate limiting enabled) and Scenario 9 (failures under load)
powershell -ExecutionPolicy Bypass -File load-tests/run-scenarios.ps1 -Scenarios @("10")
powershell -ExecutionPolicy Bypass -File load-tests/run-failures.ps1

# Drain 9C backlog + integrity check, then full 30-minute soak (Scenario 8)
powershell -ExecutionPolicy Bypass -File load-tests/run-soak.ps1 -Duration "30m"
```

---

## Results Summary (All 10 Scenarios)

Exact unrounded values from k6 `--summary-export` JSONs (recorded as originally executed; not re-run or rewritten).

| # | Scenario | Reqs | Actual RPS | p50 (ms) | p95 (ms) | p99 (ms) | Error Rate | Checks | Dropped Iters | Script Thresholds | Drain / Integrity |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |
| 1 | Smoke (`2` VUs, `30s`) | `626` | `20.453679` | `15.624032` | `57.024481` | `112.626056` | `0.00%` (`0/626`) | `100.00%` (`624/624`) | `0` | **PASS** (`fail<0.5%`, `p95<300`, `p99<750`, `checks>99.9%`) | **PASS** (`0` viol.) |
| 2 | Cached Reads (ramp to `10,000/s` stretch) | `134,855` | `1148.804108` | `318.992159` | `629.976104` | `1028.843928` | `0.002966%` (`4/134,855`) | `99.997%` (`134,830/134,834`) | `204,090` (`1738.60/s`) | **FAIL** (script `<100`/`<250` & plan `<50`/`<150` breached) | Read-only (n/a) |
| 3 | Uncached Search (`0→20→50→0` VUs, `85s`) | `32,919` | `387.271338` | `9.290402` | `15.236074` | `21.086995` | `0.00%` (`0/32,919`) | `100.00%` (`65,838/65,838`) | `0` | **PASS** (`fail<1%`, `p95<300`, `p99<750`, `checks>99%`) | Read-only (n/a) |
| 4 | Full Order Flow (`0→10→20→0` VUs, `80s`) | `2,008` | `24.999388` | `23.492081` | `45.394318` (checkout `51.982560`, confirm `2066`) | `115.186467` (checkout `81.697421`, confirm `2102.01`) | `0.00%` (`0/2,008`) | `100.00%` (`1,902/1,902`) | `0` | **PASS** (checkout `p95<500`/`p99<1200`, confirm `p95<15000`/`p99<30000`, `checks>99%`) | **PASS** (`0` viol.) |
| 5 | Flash Sale (`120` VUs × `3` iters, cap `200`, limit `2`) | `481` | `4.664063` | `22151.925028` | `59995.456737` | `59995.896336` | `22.453222%` (`108/481`) | `70.00%` (`252/360`) | `0` | **FAIL** (`fail<1%`, `p95<2000`, `p99<5000`, `checks>99%` breached) | **PASS** (`0` viol.) |
| 6 | Idempotency Duplicates (`10` VUs × `5` × `10` parallel) | `510` | `381.489102` | `114.085715` | `266.781951` | `306.804974` | `0.00%` (`0/510`) | `100.00%` (`1,050/1,050`) | `0` | **PASS** (`fail<1%`, `p95<500`, `p99<1200`, `checks>99%`) | **PASS** (`0` viol.) |
| 7 | Stress & Spike (`0→300→0`, spike `350` VUs) | `109,738` | `707.607323` | `48.89929` | `768.300189` | `1286.256977` | `1.856239%` (`2,037/109,738`) | `98.1335%` (`107,099/109,136`) | `0` | **PASS** (k6 script); **initial 180s drain FAIL** (`7,941` left), drained after `+115.4s` | **PASS after full drain** (`0` viol.) |
| 8 | Soak (`20` VUs, `30m28.7s`) | `211,170` | `115.478575` | `7.909590` | `34.467704` | `47.665545` | `0.001421%` (`3/211,170`) | `99.9986%` (`211,107/211,110`) | `0` | **PASS** (`fail<1%`, `p95<500`, `p99<1200`, `checks>99%`) | **PASS** (`0` viol.) |
| 9A | Failure: Redis stop `20s` & restart (`10` VUs) | `3,532` | `70.388674` | `17.291529` | `67.371218` | `174.326466` | `0.00%` (`0/3,532`) | `100.00%` (`3,522/3,522`) | `0` | **PASS** (`catalog_list<1%`, `catalog_detail<1%`, `checks>99%`) | **PASS** (`0` viol.) |
| 9B | Failure: Kafka stop `20s` & restart (`10` VUs) | `5,902` | `97.934526` | `25.77959` | `51.809633` | `65.086051` | `0.00%` (`0/5,902`) | `100.00%` (`5,892/5,892`) | `0` | **PASS** (`cart_checkout<2%`, `checks>98%`) | **PASS** (`0` viol.) |
| 9C | Failure: Load-app JVM stop & restart (`10` VUs) | `4,687` | `77.659127` | `12.933197` | `67.522958` | `118.518689` | **`29.037764%` (`1,361/4,687`)** | `70.9001%` (`3,316/4,677`) | `0` | **PASS** (`p95<2000`; `1,361` requests failed during restart outage) | **PASS** (`0` viol.) |
| 10 | Rate Limit Check (`DIBSKART_RATELIMIT_ENABLED=true`) | `30` | `18.266292` | `35.615386` | `144.121322` | n/a | `0.00%` (`0/30` unexpected) | `100.00%` (`8/8`) | `0` | **PASS** (`checks==1`) | **PASS** (`0` viol.) |

---

## Key Scenario Details

### Scenario 2 — Cached Reads (`10,000 req/s` stretch goal)
- Sustained **`1,148.80 req/s`** (`134,855` total requests) on this single shared machine before hitting `maxVUs: 800` saturation (`204,090` dropped iterations).
- `4` requests out of `134,855` failed with client `dial: i/o timeout` on the Docker host-gateway loopback (`0` HTTP `4xx`/`5xx`).
- Breached **both** the approved plan thresholds (`p95 < 50ms`, `p99 < 150ms`) and the script thresholds (`p95 < 100ms`, `p99 < 250ms`): actual `p50=318.99ms`, `p95=629.98ms`, `p99=1028.84ms`.

### Scenario 4 — Full Order Flow
- All **`634`** orders placed reached `CONFIRMED` within `min=1037ms`, `med=1049ms`, `p95=2066ms`, `p99=2102.01ms`, `max=2277ms` (`0.00%` errors, `100%` checks).

### Scenario 5 — Flash Sale (`120` concurrent buyers, `cap=200`, `perUserLimit=2`)
- k6 counters (`05-flash-sale-summary.json`, `360` iterations, `481` total HTTP requests): `flash_sale_accepted_201=217`, `flash_sale_sold_out_409=30`, `flash_sale_user_limit_409=5`, `flash_sale_unexpected_response=108` (`http_req_failed=108`).
- **SQL & Prometheus ground truth (no overselling, zero violations):**
  - `flash_sales`: `sale_quantity = 200`, `reserved_quantity = 200`, `per_user_limit = 2`
  - Flash-sale orders in PostgreSQL: **`200 CONFIRMED`** (`200` distinct idempotency keys), **`49 EXPIRED`** (`49` distinct idempotency keys) = **`249` total orders** (the burst stretched to `102s`, past the `60s` payment deadline, so `49` early orders expired and released their reserved units cleanly for later buyers)
  - `flash_sale_user_purchases`: `119` users, `max_reserved = 2`
  - Prometheus deltas across Scenario 05 (`2026-12-28T14:46:10Z` → `14:48:05Z`):
    - `POST /api/v1/auth/login`: `200`: `121` (`142 - 21`: `1` in `setup()` + `120` VUs), `500`: `1` (`122` total logins)
    - `POST /api/v1/orders`: `201`: **`249`**, `409`: **`35`** (`30` sold out + `5` user limit), `500`: **`75`** (`359` total order requests)
    - Server total: `122 + 359 = 481` (matches k6 `http_reqs = 481` exactly)
- **Reconciliation of `217` (k6) vs. `249` (DB) and the `33` non-`/orders`-`500` failures:**
  - k6 logged **`105`** `Request Failed` (`request timeout` at `60s`) warnings: **`104`** on `POST /api/v1/orders` and **`1`** on `POST /api/v1/auth/login`. The remaining **`3`** of k6's `108` failures have no `Request Failed` warning, matching `3` HTTP `500` responses returned before the `60s` client timeout.
  - Because `249 - 217 = 32`, **`32`** of the `104` timed-out `POST /api/v1/orders` requests **actually committed HTTP `201` on the server after k6 timed out waiting at `60s`** (`217 + 32 = 249`).
  - The other **`72`** timed-out `POST /api/v1/orders` requests plus the `3` that returned before timeout account for all **`75`** server HTTP `500`s on `POST /api/v1/orders`.
  - All **`108`** k6 failures therefore break down as: **`75`** `POST /api/v1/orders` HTTP `500`s + **`1`** `POST /api/v1/auth/login` HTTP `500` / `60s` timeout (causing that iteration to skip `POST /api/v1/orders`) + **`32`** `POST /api/v1/orders` client `60s` timeouts where the server committed `201`.
  - *(Note: per-request server logs from Scenario 05 were overwritten by later app restarts, so the `3` vs. `72` split is inferred from `108 - 105 = 3`; the aggregate status totals are verified directly from Prometheus, PostgreSQL, `05-flash-sale-summary.json`, and k6 warnings.)*
- **Root cause of the `HikariPool-1` timeouts / HTTP `500`s:**
  - `AuthService.login()` (and `register()`) is annotated `@Transactional(readOnly = true)` (`@Transactional` on `register`), so **Hikari database connections are held while CPU-bound BCrypt executes**.
  - When all `120` VUs logged in simultaneously at `t=0`, all `30` Hikari connections filled (`total=30, active=30, idle=0, waiting=91`), starving `POST /orders`, `POST /auth/login`, `OutboxPublisher`, and schedulers and causing `75` `POST /orders` + `1` `POST /auth/login` `CannotCreateTransactionException` (`30000ms` pool timeout).

### Scenario 6 — Idempotency Duplicates
- `50` batches × `10` concurrent identical `POST /api/v1/orders` requests (`510` total HTTP requests including auth).
- **`50 / 50`** batches returned the exact same `order.id` across all `10` parallel requests (`0.00%` failed, `0` duplicate orders/payments).

### Scenario 7 — Stress & Spike (`0→300`, spike `350` VUs)
- Prometheus HTTP status breakdown across Scenarios 1–7 (as of `2026-12-28T14:52:05Z`):
  - `/api/v1/cart/checkout`: `12,214`×`201`, `1,997`×`409`, **`0`×`500`**
  - `/api/v1/products`: `148,650`×`200`, **`0`×`500`**
  - `/api/v1/products/{productId}`: `101,083`×`200`, **`0`×`500`**
  - `/api/v1/orders`: `450`×`200`, `299`×`201`, `35`×`409`, `75`×`500` (all `75` from Scenario 05)
  - `/api/v1/auth/login`: `754`×`200`, `7`×`401`, `1`×`500` (from Scenario 05)
- Zero `ERROR` or `WARN` lines occurred in the application log during Scenarios 6 or 7.
- The `1,997` checkout `409` responses came from `350` VUs sharing `120` customer accounts (concurrent cart checkout race). The remaining `40` failures (`38` catalog, `2` search) were client `dial: i/o timeout` on Docker host-gateway loopback.
- **Drain bottleneck:** After Scenario 7, `7,941` outbox rows remained unpublished at the `180s` mark (`~295s` total drain once resumed). Default `dibskart.outbox.batch-size = 10` every `500ms` caps publishing at **`~20 events/sec`**. As a result, `11,133` orders passed the `60s` payment deadline before `PaymentRequested` published, expired cleanly, released stock, and refunded `421` late successes (`0` violations).

### Scenario 8 — 30-Minute Soak (`20` VUs, `30m28.7s`)
- `66,300` complete iterations (`0` interrupted), `211,170` requests (`115.48 req/s`), `3` `dial: i/o timeout` errors (`0.001421%`).
- JWT tokens (`900s` TTL) refreshed seamlessly midway through the 30-minute run.
- Prometheus samples (`load-tests/results/08-soak-metrics.jsonl`, sampled every `60s`, samples `1`–`30`):
  - **JVM Heap:** `min=62,426,944` bytes (`59.53 MiB`), `max=133,525,744` bytes (`127.34 MiB`), `t=5m: 61.5 MiB`, `t=10m: 120.3 MiB`, `t=15m: 122.6 MiB`, `t=20m: 72.1 MiB`, `t=25m: 98.2 MiB`, `t=30m: 89.2 MiB` (steady GC sawtooth; ~`19` GC pauses/min, `gcPauseCount` went from `23` at sample 1 to `583` at sample 30).
  - **CPU:** `0.0242`–`0.0373` steady state (`~2.4%`–`3.7%` of machine; `0.0898` at sample 1 warmup).
  - **Outbox pending:** `0`–`21` rows throughout.
  - **Kafka lag sum:** `0`–`2` messages throughout.
- Note: k6 emitted a warning at `t=25m` (`100024` unique time series) due to unique order/product UUIDs in raw request URLs; future scripts should pass `{ tags: { name: '...' } }` to k6.

### Scenario 9C — Load-App JVM Stop & Restart Under Load (`10` VUs, `60.4s`)
- Total HTTP requests: `4,687` (`1,284` iterations).
- **Failed requests during restart: `1,361 / 4,687` (`29.037764%`)**, `3,326` succeeded (exact breakdown from `09-app-restart-summary.json` and `09-app_restart.err.log`):
  - `catalog_list` (`GET /api/v1/products`): `832` passed, **`452` failed** (`450` `connection refused`, `2` `dial i/o timeout`)
  - `catalog_detail` (`GET /api/v1/products/{id}`): `834` passed, **`450` failed** (`449` `connection refused`, `1` `dial i/o timeout`)
  - `cart_put` (`PUT /api/v1/cart/items/{id}`): `825` passed, **`459` failed** (`449` `connection refused`, `10` `EOF` when the JVM terminated mid-request)
  - `cart_checkout` (`POST /api/v1/cart/checkout`): `825` passed, `0` failed (k6 only invoked checkout when `cart_put` returned `200`; `459` iterations stopped after `cart_put` failed)
- Note: `09-app-restart` initially hit a log filename typo in `run-failures.ps1` (`09-app-restart.out.log` vs `09-app_restart.out.log`), which stopped the JVM in `finally` before drain ran. `verify-drain.ps1` correctly failed with `outbox=204, pendingOrders=423, totalLag=328`. Restarting the load app drained it cleanly to `0` with `0` SQL violations. Fixed the filename in `load-tests/run-failures.ps1`.

---

## Final Cumulative Database Totals (After All Scenarios)

| Table / Status | Count |
| --- | ---: |
| `orders` (`CONFIRMED`) | `17,065` |
| `orders` (`EXPIRED`) | `11,556` |
| `payments` (total) | `17,579` |
| `payment_refunds` (`REFUNDED`) | `514` |
| `notifications` (total) | `29,135` (`17,065 + 11,556 + 514`) |
| `outbox_events` unpublished | `0` |
| `orders` `PENDING_PAYMENT` | `0` |
| Kafka consumer lag (all 4 groups) | `0` |
| DLT messages (all 4 DLT topics) | `0` |
| Exact SQL conservation & integrity violations (all 8 checks) | **`0`** |

---

## Re-Run After Script Edits (2026-12-29)

Original results above were left untouched. After removing hardcoded fallback passwords/secrets from `run-scenarios.ps1`, `run-failures.ps1`, and `run-soak.ps1` and replacing dummy wrong-password probe literals in `start-load-app.ps1` and `10-rate-limit-check.js` with runtime-generated random values, both the smoke test and Scenario 10 were re-run against the isolated `dibskart-load` stack (no volumes deleted):

| Scenario | Reqs | Actual RPS | p50 (ms) | p95 (ms) | p99 (ms) | Error Rate | Checks | Thresholds | Drain / Integrity |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |
| Smoke re-run (`01-smoke.js`) | `598` | `19.831299` | `16.957717` | `67.850401` | `148.562681` | `0.00%` (`0/598`) | `100.00%` (`596/596`) | **PASS** | **PASS** (`0` viol.) |
| Scenario 10 re-run (`10-rate-limit-check.js`) | `30` | `17.123179` | `38.289705` | `149.026353` | n/a (max `269.536701`) | `0.00%` (`0/30` unexpected) | `100.00%` (`8/8`) | **PASS** | **PASS** (`0` viol.; immediate check hit transient consumer rebalance warning, passed after drain) |

---

## Observed Bottlenecks & Recommended Follow-Ups (Not Yet Changed)

1. **`AuthService.login()` and `register()` hold DB connections during BCrypt:** Remove `@Transactional` from around `passwordEncoder.matches(...)` / `passwordEncoder.encode(...)` so DB connections are acquired only for the fast `SELECT` / `INSERT`. This directly caused Scenario 05's `HikariPool-1` starvation (`75` `500`s).
2. **Outbox publisher throughput cap (`batch-size=10`, `poll-interval-ms=500` = `~20 events/s`):** Raise batch size, lower poll interval, or publish continuously while pending rows exist so burst checkouts do not expire past the `60s` payment deadline while waiting in the outbox.
3. **k6 test-script improvements:** Use distinct user accounts per VU in `07-stress-spike.js` to avoid artificial `409 EMPTY_CART` races, add explicit `name` tags to k6 URLs with UUIDs in `08-soak.js`, add post-spike recovery thresholds in `07-stress-spike.js`, include `GET /api/v1/notifications` in `04-full-order-flow.js`, probe `/actuator/health` during the Redis outage in `09`, and assert `"RATE_LIMIT_EXCEEDED"` in `10-rate-limit-check.js`.
4. **Shared-machine / JDK 21 note:** Re-run cached reads from a dedicated load generator host against a dedicated app host running **JDK 21** to match `pom.xml` before drawing production capacity conclusions.

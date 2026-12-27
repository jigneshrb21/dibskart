package com.dibskart;

import com.dibskart.auth.AuthResponse;
import com.dibskart.cart.CartResponse;
import com.dibskart.cart.SetCartItemRequest;
import com.dibskart.common.error.ApiError;
import com.dibskart.inventory.AddStockRequest;
import com.dibskart.inventory.StockResponse;
import com.dibskart.order.OrderResponse;
import com.dibskart.order.OrderService;
import com.dibskart.order.PlaceOrderRequest;
import com.dibskart.product.CreateProductRequest;
import com.dibskart.product.ProductResponse;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class Phase5CartAndMultiItemOrdersIntegrationTest extends AbstractPostgresIntegrationTest {

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Test
    void cartCrudAndOwnershipWorkWithoutReservingStockAndUseLiveServerPricesAtCheckout() {
        String adminToken = loginAsAdmin();
        ProductResponse p1 = createProduct("P5B-CRUD-1", "Keyboard", 4000L, "USD", adminToken);
        ProductResponse p2 = createProduct("P5B-CRUD-2", "Mouse", 2500L, "USD", adminToken);
        addStock(p1.id(), 10, adminToken);
        addStock(p2.id(), 10, adminToken);

        AuthResponse alice = registerAndLoginCustomer("cart-alice@dibskart.test", "StrongPass123!");
        AuthResponse bob = registerAndLoginCustomer("cart-bob@dibskart.test", "StrongPass123!");

        // Unauthenticated cart access returns 401
        assertThat(restTemplate.getForEntity(baseUrl() + "/api/v1/cart", ApiError.class).getStatusCode())
                .isEqualTo(HttpStatus.UNAUTHORIZED);

        // Empty cart initially
        CartResponse emptyCart = getCart(alice.accessToken());
        assertThat(emptyCart.userId()).isEqualTo(alice.user().id());
        assertThat(emptyCart.items()).isEmpty();
        assertThat(emptyCart.distinctItems()).isZero();
        assertThat(emptyCart.totalQuantity()).isZero();
        assertThat(emptyCart.estimatedTotalCents()).isZero();

        // Set items in Alice's cart
        CartResponse afterP1 = setCartItem(p1.id(), 2, alice.accessToken());
        assertThat(afterP1.distinctItems()).isEqualTo(1);
        assertThat(afterP1.estimatedTotalCents()).isEqualTo(8000L);

        CartResponse afterP2 = setCartItem(p2.id(), 3, alice.accessToken());
        assertThat(afterP2.distinctItems()).isEqualTo(2);
        assertThat(afterP2.totalQuantity()).isEqualTo(5);
        assertThat(afterP2.estimatedTotalCents()).isEqualTo(15500L);

        // Cart does NOT reserve stock
        assertThat(availableStock(p1.id())).isEqualTo(10);
        assertThat(availableStock(p2.id())).isEqualTo(10);

        // Bob's cart is isolated
        assertThat(getCart(bob.accessToken()).items()).isEmpty();

        // Update P1 quantity and remove P2
        CartResponse updatedP1 = setCartItem(p1.id(), 4, alice.accessToken());
        assertThat(updatedP1.items()).hasSize(2);
        CartResponse removedP2 = removeCartItem(p2.id(), alice.accessToken());
        assertThat(removedP2.items()).hasSize(1);
        assertThat(removedP2.items().get(0).quantity()).isEqualTo(4);

        // Clear cart
        ResponseEntity<Void> clearRes = restTemplate.exchange(
                baseUrl() + "/api/v1/cart",
                HttpMethod.DELETE,
                new HttpEntity<>(bearerHeaders(alice.accessToken())),
                Void.class
        );
        assertThat(clearRes.getStatusCode()).isEqualTo(HttpStatus.NO_CONTENT);
        assertThat(getCart(alice.accessToken()).items()).isEmpty();

        // Server reads live price at checkout and clears cart in same transaction
        setCartItem(p1.id(), 2, alice.accessToken());
        setCartItem(p2.id(), 1, alice.accessToken());
        jdbcTemplate.update("UPDATE products SET price_cents = 5500 WHERE id = ?", p1.id());

        ResponseEntity<OrderResponse> checkoutRes = checkoutCart("checkout-live-price", alice.accessToken());
        assertThat(checkoutRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        OrderResponse order = checkoutRes.getBody();
        assertThat(order).isNotNull();
        assertThat(order.totalQuantity()).isEqualTo(3);
        assertThat(order.totalPriceCents()).isEqualTo(2 * 5500L + 2500L);
        assertThat(order.items()).hasSize(2);
        assertThat(availableStock(p1.id())).isEqualTo(8);
        assertThat(availableStock(p2.id())).isEqualTo(9);
        assertThat(getCart(alice.accessToken()).items()).isEmpty();
    }

    @Test
    void allOrNothingWhenOneItemIsShortKeepsStockAndCartIntact() {
        String adminToken = loginAsAdmin();
        ProductResponse p1 = createProduct("P5B-AON-1", "Item One", 1000L, "USD", adminToken);
        ProductResponse p2 = createProduct("P5B-AON-2", "Item Two", 2000L, "USD", adminToken);
        addStock(p1.id(), 10, adminToken);
        addStock(p2.id(), 1, adminToken);

        String customerToken = registerAndLoginCustomer("aon@dibskart.test", "StrongPass123!").accessToken();
        setCartItem(p1.id(), 4, customerToken);
        setCartItem(p2.id(), 2, customerToken); // short by 1

        HttpHeaders headers = bearerHeaders(customerToken);
        headers.set("Idempotency-Key", "aon-checkout-key");
        ResponseEntity<ApiError> failedCheckout = restTemplate.exchange(
                baseUrl() + "/api/v1/cart/checkout",
                HttpMethod.POST,
                new HttpEntity<>(headers),
                ApiError.class
        );
        assertThat(failedCheckout.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(failedCheckout.getBody().code()).isEqualTo("INSUFFICIENT_STOCK");

        // No stock taken for p1 or p2, no orders created, cart kept intact
        assertThat(availableStock(p1.id())).isEqualTo(10);
        assertThat(availableStock(p2.id())).isEqualTo(1);
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM orders", Integer.class)).isZero();
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM order_items", Integer.class)).isZero();
        assertThat(getCart(customerToken).items()).hasSize(2);

        // Direct POST /api/v1/orders is also all-or-nothing
        HttpHeaders orderHeaders = bearerHeaders(customerToken);
        orderHeaders.set("Idempotency-Key", "aon-direct-key");
        ResponseEntity<ApiError> failedDirect = restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(new PlaceOrderRequest(List.of(
                        new PlaceOrderRequest.OrderItemRequest(p1.id(), 4),
                        new PlaceOrderRequest.OrderItemRequest(p2.id(), 2)
                )), orderHeaders),
                ApiError.class
        );
        assertThat(failedDirect.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(availableStock(p1.id())).isEqualTo(10);
        assertThat(availableStock(p2.id())).isEqualTo(1);
    }

    @Test
    void enforcesItemLimitsDuplicateProductsAndMixedCurrencyErrorCode() {
        String adminToken = loginAsAdmin();
        ProductResponse usd1 = createProduct("P5B-LIM-USD1", "USD One", 1000L, "USD", adminToken);
        ProductResponse eur1 = createProduct("P5B-LIM-EUR1", "EUR One", 1000L, "EUR", adminToken);
        addStock(usd1.id(), 10, adminToken);
        addStock(eur1.id(), 10, adminToken);

        String customerToken = registerAndLoginCustomer("limits@dibskart.test", "StrongPass123!").accessToken();

        // Mixed currency rejected in cart with MIXED_CURRENCY_ORDER
        setCartItem(usd1.id(), 1, customerToken);
        ResponseEntity<ApiError> mixedCartRes = restTemplate.exchange(
                baseUrl() + "/api/v1/cart/items/" + eur1.id(),
                HttpMethod.PUT,
                new HttpEntity<>(new SetCartItemRequest(1), bearerHeaders(customerToken)),
                ApiError.class
        );
        assertThat(mixedCartRes.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(mixedCartRes.getBody().code()).isEqualTo("MIXED_CURRENCY_ORDER");

        // Mixed currency rejected in POST /api/v1/orders with MIXED_CURRENCY_ORDER
        HttpHeaders orderHeaders = bearerHeaders(customerToken);
        orderHeaders.set("Idempotency-Key", "mixed-direct-order");
        ResponseEntity<ApiError> mixedOrderRes = restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(new PlaceOrderRequest(List.of(
                        new PlaceOrderRequest.OrderItemRequest(usd1.id(), 1),
                        new PlaceOrderRequest.OrderItemRequest(eur1.id(), 1)
                )), orderHeaders),
                ApiError.class
        );
        assertThat(mixedOrderRes.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(mixedOrderRes.getBody().code()).isEqualTo("MIXED_CURRENCY_ORDER");
        assertThat(availableStock(usd1.id())).isEqualTo(10);
        assertThat(availableStock(eur1.id())).isEqualTo(10);

        // Duplicate productId in POST /api/v1/orders rejected
        orderHeaders.set("Idempotency-Key", "dup-product-order");
        ResponseEntity<ApiError> dupProdRes = restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(new PlaceOrderRequest(List.of(
                        new PlaceOrderRequest.OrderItemRequest(usd1.id(), 1),
                        new PlaceOrderRequest.OrderItemRequest(usd1.id(), 2)
                )), orderHeaders),
                ApiError.class
        );
        assertThat(dupProdRes.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(dupProdRes.getBody().code()).isEqualTo("INVALID_ORDER_REQUEST");

        // Exceeding MAX_DISTINCT_ITEMS_PER_ORDER (50) rejected in cart and POST /api/v1/orders
        restTemplate.exchange(baseUrl() + "/api/v1/cart", HttpMethod.DELETE,
                new HttpEntity<>(bearerHeaders(customerToken)), Void.class);
        List<PlaceOrderRequest.OrderItemRequest> fiftyOneItems = new ArrayList<>();
        for (int i = 0; i < OrderService.MAX_DISTINCT_ITEMS_PER_ORDER; i++) {
            ProductResponse p = createProduct("P5B-MAX-" + i, "Max " + i, 500L, "USD", adminToken);
            setCartItem(p.id(), 1, customerToken);
            fiftyOneItems.add(new PlaceOrderRequest.OrderItemRequest(p.id(), 1));
        }
        ProductResponse fiftyFirst = createProduct("P5B-MAX-50", "Max 50", 500L, "USD", adminToken);
        fiftyOneItems.add(new PlaceOrderRequest.OrderItemRequest(fiftyFirst.id(), 1));

        ResponseEntity<ApiError> cartOverLimit = restTemplate.exchange(
                baseUrl() + "/api/v1/cart/items/" + fiftyFirst.id(),
                HttpMethod.PUT,
                new HttpEntity<>(new SetCartItemRequest(1), bearerHeaders(customerToken)),
                ApiError.class
        );
        assertThat(cartOverLimit.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(cartOverLimit.getBody().code()).isEqualTo("CART_LIMIT_EXCEEDED");

        orderHeaders.set("Idempotency-Key", "too-many-items");
        ResponseEntity<ApiError> orderOverLimit = restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(new PlaceOrderRequest(fiftyOneItems), orderHeaders),
                ApiError.class
        );
        assertThat(orderOverLimit.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(orderOverLimit.getBody().code()).isEqualTo("VALIDATION_ERROR");
    }

    @Test
    void retryingCheckoutWithSameKeyReturnsSameOrderEvenWhenCartIsEmpty() {
        String adminToken = loginAsAdmin();
        ProductResponse p1 = createProduct("P5B-RETRY-1", "Retry Item", 3000L, "USD", adminToken);
        addStock(p1.id(), 10, adminToken);

        String customerToken = registerAndLoginCustomer("retry-cart@dibskart.test", "StrongPass123!").accessToken();
        setCartItem(p1.id(), 2, customerToken);

        ResponseEntity<OrderResponse> first = checkoutCart("retry-checkout-key", customerToken);
        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(getCart(customerToken).items()).isEmpty();

        // Retry with same key while cart is empty returns 200 OK with the original order
        ResponseEntity<OrderResponse> replay = checkoutCart("retry-checkout-key", customerToken);
        assertThat(replay.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(replay.getBody()).isEqualTo(first.getBody());
        assertThat(availableStock(p1.id())).isEqualTo(8);
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM orders", Integer.class)).isEqualTo(1);
    }

    @Test
    void twoConcurrentCheckoutsWithDifferentKeysCreateOnlyOneOrder() throws Exception {
        String adminToken = loginAsAdmin();
        ProductResponse p1 = createProduct("P5B-CONC-1", "Conc Item", 2000L, "USD", adminToken);
        addStock(p1.id(), 10, adminToken);

        String customerToken = registerAndLoginCustomer("conc-cart@dibskart.test", "StrongPass123!").accessToken();
        setCartItem(p1.id(), 3, customerToken);

        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch start = new CountDownLatch(1);
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            Future<ResponseEntity<String>> f1 = executor.submit(() -> {
                ready.countDown();
                start.await();
                return checkoutRaw("conc-key-1", customerToken);
            });
            Future<ResponseEntity<String>> f2 = executor.submit(() -> {
                ready.countDown();
                start.await();
                return checkoutRaw("conc-key-2", customerToken);
            });

            ready.await(10, TimeUnit.SECONDS);
            start.countDown();

            ResponseEntity<String> r1 = f1.get(15, TimeUnit.SECONDS);
            ResponseEntity<String> r2 = f2.get(15, TimeUnit.SECONDS);

            List<Integer> statuses = List.of(r1.getStatusCode().value(), r2.getStatusCode().value());
            assertThat(statuses).containsExactlyInAnyOrder(201, 409);
            assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM orders", Integer.class)).isEqualTo(1);
            assertThat(availableStock(p1.id())).isEqualTo(7);
        }
    }

    @Test
    void cartEditRacingCheckoutNeverSilentlyLosesAddedItem() throws Exception {
        String adminToken = loginAsAdmin();
        ProductResponse p1 = createProduct("P5B-RACE-1", "First Item", 1000L, "USD", adminToken);
        ProductResponse p2 = createProduct("P5B-RACE-2", "Added During Checkout", 2000L, "USD", adminToken);
        addStock(p1.id(), 50, adminToken);
        addStock(p2.id(), 50, adminToken);

        AuthResponse customer = registerAndLoginCustomer("race-edit@dibskart.test", "StrongPass123!");

        // Part 1: Deterministic lock check - hold carts FOR UPDATE while PUT runs on another thread.
        setCartItem(p1.id(), 1, customer.accessToken());
        CountDownLatch lockHeld = new CountDownLatch(1);
        CountDownLatch releaseLock = new CountDownLatch(1);

        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            Future<Void> lockHolder = executor.submit(() -> {
                new TransactionTemplate(transactionManager).executeWithoutResult(status -> {
                    jdbcTemplate.queryForObject(
                            "SELECT user_id FROM carts WHERE user_id = ? FOR UPDATE",
                            UUID.class,
                            customer.user().id()
                    );
                    lockHeld.countDown();
                    try {
                        releaseLock.await(10, TimeUnit.SECONDS);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                    // Simulate checkout clearing cart before releasing lock
                    jdbcTemplate.update("DELETE FROM cart_items WHERE user_id = ?", customer.user().id());
                });
                return null;
            });

            assertThat(lockHeld.await(10, TimeUnit.SECONDS)).isTrue();
            Future<CartResponse> putFuture = executor.submit(() -> setCartItem(p2.id(), 2, customer.accessToken()));

            // PUT must wait for lockHolder to release before completing, then persist p2.
            Thread.sleep(150);
            assertThat(putFuture.isDone()).isFalse();
            releaseLock.countDown();

            lockHolder.get(10, TimeUnit.SECONDS);
            CartResponse afterPut = putFuture.get(10, TimeUnit.SECONDS);
            assertThat(afterPut.items())
                    .extracting(CartResponse.CartItemResponse::productId)
                    .containsExactly(p2.id());
        }

        // Part 2: Concurrent PUT p2 racing POST /cart/checkout across multiple rounds.
        for (int round = 0; round < 10; round++) {
            restTemplate.exchange(baseUrl() + "/api/v1/cart", HttpMethod.DELETE,
                    new HttpEntity<>(bearerHeaders(customer.accessToken())), Void.class);
            setCartItem(p1.id(), 1, customer.accessToken());

            CountDownLatch ready = new CountDownLatch(2);
            CountDownLatch go = new CountDownLatch(1);
            String key = "race-round-" + round;

            try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
                Future<ResponseEntity<OrderResponse>> checkoutFuture = executor.submit(() -> {
                    ready.countDown();
                    go.await();
                    return checkoutCart(key, customer.accessToken());
                });
                Future<CartResponse> editFuture = executor.submit(() -> {
                    ready.countDown();
                    go.await();
                    return setCartItem(p2.id(), 2, customer.accessToken());
                });

                ready.await(10, TimeUnit.SECONDS);
                go.countDown();

                OrderResponse order = checkoutFuture.get(15, TimeUnit.SECONDS).getBody();
                editFuture.get(15, TimeUnit.SECONDS);
                assertThat(order).isNotNull();

                int orderedP2Qty = order.items().stream()
                        .filter(i -> i.productId().equals(p2.id()))
                        .mapToInt(OrderResponse.OrderItemResponse::quantity)
                        .sum();
                int cartP2Qty = getCart(customer.accessToken()).items().stream()
                        .filter(i -> i.productId().equals(p2.id()))
                        .mapToInt(CartResponse.CartItemResponse::quantity)
                        .sum();

                assertThat(orderedP2Qty + cartP2Qty).isEqualTo(2);
            }
        }
    }

    @Test
    void realFlywayMigrationFromV5ToV6CopiesExistingOrdersAndOrderActivity() throws Exception {
        String dbName = "dibskart_v6_mig_test_" + UUID.randomUUID().toString().replace("-", "");
        String baseAdminUrl = POSTGRES.getJdbcUrl().replace("/dibskart_test", "/postgres");
        String targetUrl = POSTGRES.getJdbcUrl().replace("/dibskart_test", "/" + dbName);

        try (Connection adminConn = DriverManager.getConnection(baseAdminUrl, POSTGRES.getUsername(), POSTGRES.getPassword());
             Statement stmt = adminConn.createStatement()) {
            stmt.execute("CREATE DATABASE " + dbName);
        }

        try {
            Flyway.configure()
                    .dataSource(targetUrl, POSTGRES.getUsername(), POSTGRES.getPassword())
                    .locations("classpath:db/migration")
                    .target("5")
                    .load()
                    .migrate();

            UUID userId = UUID.randomUUID();
            UUID productId = UUID.randomUUID();
            UUID orderId = UUID.randomUUID();
            UUID activityId = UUID.randomUUID();
            UUID eventId = UUID.randomUUID();
            String legacyHash = sha256(productId + ":" + 3);

            try (Connection migConn = DriverManager.getConnection(targetUrl, POSTGRES.getUsername(), POSTGRES.getPassword())) {
                JdbcTemplate migJdbc = new JdbcTemplate(new SingleConnectionDataSource(migConn, true));
                migJdbc.update(
                        "INSERT INTO users (id, email, password_hash, role) VALUES (?, 'v5@dibskart.test', 'hash', 'CUSTOMER')",
                        userId
                );
                migJdbc.update(
                        "INSERT INTO products (id, sku, name, description, price_cents, currency) VALUES (?, 'V5-SKU', 'V5 Item', 'Desc', 2500, 'USD')",
                        productId
                );
                migJdbc.update(
                        "INSERT INTO inventory (product_id, available_quantity) VALUES (?, 7)",
                        productId
                );
                migJdbc.update("""
                        INSERT INTO orders (
                            id, user_id, product_id, quantity, unit_price_cents, total_price_cents,
                            currency, status, idempotency_key, request_hash, payment_deadline_at
                        ) VALUES (?, ?, ?, 3, 2500, 7500, 'USD', 'CONFIRMED', 'v5-key', ?, NOW() + INTERVAL '60 seconds')
                        """, orderId, userId, productId, legacyHash);
                migJdbc.update("""
                        INSERT INTO order_activity (
                            id, event_id, order_id, product_id, event_type, quantity, total_cents, currency, occurred_at
                        ) VALUES (?, ?, ?, ?, 'OrderConfirmed', 3, 7500, 'USD', NOW())
                        """, activityId, eventId, orderId, productId);
            }

            // Migrate V5 -> V6 with real Flyway
            Flyway.configure()
                    .dataSource(targetUrl, POSTGRES.getUsername(), POSTGRES.getPassword())
                    .locations("classpath:db/migration")
                    .load()
                    .migrate();

            try (Connection migConn = DriverManager.getConnection(targetUrl, POSTGRES.getUsername(), POSTGRES.getPassword())) {
                JdbcTemplate migJdbc = new JdbcTemplate(new SingleConnectionDataSource(migConn, true));

                List<String> droppedCols = migJdbc.queryForList("""
                        SELECT column_name
                        FROM information_schema.columns
                        WHERE table_name = 'orders'
                          AND column_name IN ('product_id', 'quantity', 'unit_price_cents')
                        """, String.class);
                assertThat(droppedCols).isEmpty();

                Integer totalQty = migJdbc.queryForObject(
                        "SELECT total_quantity FROM orders WHERE id = ?",
                        Integer.class,
                        orderId
                );
                assertThat(totalQty).isEqualTo(3);

                Map<String, Object> itemRow = migJdbc.queryForMap(
                        "SELECT product_id, quantity, unit_price_cents, line_total_cents, currency FROM order_items WHERE order_id = ?",
                        orderId
                );
                assertThat(itemRow.get("product_id")).isEqualTo(productId);
                assertThat(itemRow.get("quantity")).isEqualTo(3);
                assertThat(itemRow.get("unit_price_cents")).isEqualTo(2500L);
                assertThat(itemRow.get("line_total_cents")).isEqualTo(7500L);
                assertThat(itemRow.get("currency")).isEqualTo("USD");

                Map<String, Object> activityItemRow = migJdbc.queryForMap(
                        "SELECT product_id, quantity, unit_price_cents, line_total_cents, currency FROM order_activity_items WHERE activity_id = ?",
                        activityId
                );
                assertThat(activityItemRow.get("product_id")).isEqualTo(productId);
                assertThat(activityItemRow.get("quantity")).isEqualTo(3);
                assertThat(activityItemRow.get("unit_price_cents")).isEqualTo(2500L);
                assertThat(activityItemRow.get("line_total_cents")).isEqualTo(7500L);
                assertThat(activityItemRow.get("currency")).isEqualTo("USD");
            }
        } finally {
            try (Connection adminConn = DriverManager.getConnection(baseAdminUrl, POSTGRES.getUsername(), POSTGRES.getPassword());
                 Statement stmt = adminConn.createStatement()) {
                stmt.execute("DROP DATABASE IF EXISTS " + dbName + " WITH (FORCE)");
            }
        }
    }

    private CartResponse getCart(String token) {
        ResponseEntity<CartResponse> res = restTemplate.exchange(
                baseUrl() + "/api/v1/cart",
                HttpMethod.GET,
                new HttpEntity<>(bearerHeaders(token)),
                CartResponse.class
        );
        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.OK);
        return res.getBody();
    }

    private CartResponse setCartItem(UUID productId, int quantity, String token) {
        ResponseEntity<CartResponse> res = restTemplate.exchange(
                baseUrl() + "/api/v1/cart/items/" + productId,
                HttpMethod.PUT,
                new HttpEntity<>(new SetCartItemRequest(quantity), bearerHeaders(token)),
                CartResponse.class
        );
        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.OK);
        return res.getBody();
    }

    private CartResponse removeCartItem(UUID productId, String token) {
        ResponseEntity<CartResponse> res = restTemplate.exchange(
                baseUrl() + "/api/v1/cart/items/" + productId,
                HttpMethod.DELETE,
                new HttpEntity<>(bearerHeaders(token)),
                CartResponse.class
        );
        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.OK);
        return res.getBody();
    }

    private ResponseEntity<OrderResponse> checkoutCart(String key, String token) {
        HttpHeaders headers = bearerHeaders(token);
        headers.set("Idempotency-Key", key);
        return restTemplate.exchange(
                baseUrl() + "/api/v1/cart/checkout",
                HttpMethod.POST,
                new HttpEntity<>(headers),
                OrderResponse.class
        );
    }

    private ResponseEntity<String> checkoutRaw(String key, String token) {
        HttpHeaders headers = bearerHeaders(token);
        headers.set("Idempotency-Key", key);
        return restTemplate.exchange(
                baseUrl() + "/api/v1/cart/checkout",
                HttpMethod.POST,
                new HttpEntity<>(headers),
                String.class
        );
    }

    private ProductResponse createProduct(
            String sku,
            String name,
            long priceCents,
            String currency,
            String adminToken
    ) {
        ResponseEntity<ProductResponse> res = restTemplate.exchange(
                baseUrl() + "/api/v1/products",
                HttpMethod.POST,
                new HttpEntity<>(new CreateProductRequest(sku, name, "Desc", priceCents, currency),
                        bearerHeaders(adminToken)),
                ProductResponse.class
        );
        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return res.getBody();
    }

    private StockResponse addStock(UUID productId, int quantity, String adminToken) {
        ResponseEntity<StockResponse> res = restTemplate.exchange(
                baseUrl() + "/api/v1/inventory/" + productId + "/stock",
                HttpMethod.POST,
                new HttpEntity<>(new AddStockRequest(quantity), bearerHeaders(adminToken)),
                StockResponse.class
        );
        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.OK);
        return res.getBody();
    }

    private int availableStock(UUID productId) {
        Integer qty = jdbcTemplate.queryForObject(
                "SELECT available_quantity FROM inventory WHERE product_id = ?",
                Integer.class,
                productId
        );
        return qty == null ? 0 : qty;
    }

    private String sha256(String input) throws Exception {
        byte[] bytes = MessageDigest.getInstance("SHA-256").digest(input.getBytes(StandardCharsets.UTF_8));
        return HexFormat.of().formatHex(bytes);
    }
}

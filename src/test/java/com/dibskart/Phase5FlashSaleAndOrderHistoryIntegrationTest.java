package com.dibskart;

import com.dibskart.auth.AuthResponse;
import com.dibskart.cart.CartResponse;
import com.dibskart.cart.SetCartItemRequest;
import com.dibskart.common.error.ApiError;
import com.dibskart.flashsale.CreateFlashSaleRequest;
import com.dibskart.flashsale.FlashSalePageResponse;
import com.dibskart.flashsale.FlashSaleResponse;
import com.dibskart.flashsale.FlashSaleStatus;
import com.dibskart.inventory.AddStockRequest;
import com.dibskart.inventory.StockResponse;
import com.dibskart.order.OrderPageResponse;
import com.dibskart.order.OrderResponse;
import com.dibskart.order.OrderStatus;
import com.dibskart.order.PlaceOrderRequest;
import com.dibskart.product.CreateProductRequest;
import com.dibskart.product.ProductResponse;
import com.nimbusds.jose.jwk.source.ImmutableSecret;
import jakarta.persistence.EntityManagerFactory;
import org.hibernate.SessionFactory;
import org.hibernate.stat.Statistics;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.security.oauth2.jose.jws.MacAlgorithm;
import org.springframework.security.oauth2.jwt.JwsHeader;
import org.springframework.security.oauth2.jwt.JwtClaimsSet;
import org.springframework.security.oauth2.jwt.JwtEncoder;
import org.springframework.security.oauth2.jwt.JwtEncoderParameters;
import org.springframework.security.oauth2.jwt.NimbusJwtEncoder;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

import javax.crypto.spec.SecretKeySpec;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@TestPropertySource(properties = {
        "spring.jpa.properties.hibernate.generate_statistics=true"
})
class Phase5FlashSaleAndOrderHistoryIntegrationTest extends AbstractPostgresIntegrationTest {

    @Autowired
    private EntityManagerFactory entityManagerFactory;

    private final HttpClient httpClient = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(15))
            .build();

    @Test
    void orderHistoryReturnsOnlyTokenUsersOrdersNewestFirstWithPaginationLimitsAndConstantQueryCount() {
        String adminToken = loginAsAdmin();
        AuthResponse alice = registerAndLoginCustomer("hist-alice@dibskart.test", "StrongPass123!");
        AuthResponse bob = registerAndLoginCustomer("hist-bob@dibskart.test", "StrongPass123!");

        ProductResponse p1 = createProduct("P5C-HIST-1", "Alpha", 1_000L, adminToken);
        ProductResponse p2 = createProduct("P5C-HIST-2", "Beta", 2_000L, adminToken);
        addStock(p1.id(), 100, adminToken);
        addStock(p2.id(), 100, adminToken);

        // Unauthenticated GET /api/v1/orders returns 401
        ResponseEntity<ApiError> unauth = restTemplate.getForEntity(
                baseUrl() + "/api/v1/orders",
                ApiError.class
        );
        assertThat(unauth.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);

        // Alice places 12 multi-item orders; Bob places 3 orders.
        List<UUID> aliceOrderIdsChronological = new ArrayList<>();
        for (int i = 0; i < 12; i++) {
            ResponseEntity<OrderResponse> placed = placeMultiItemOrder(
                    List.of(
                            new PlaceOrderRequest.OrderItemRequest(p1.id(), 1),
                            new PlaceOrderRequest.OrderItemRequest(p2.id(), 2)
                    ),
                    "alice-hist-" + i,
                    alice.accessToken()
            );
            assertThat(placed.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            aliceOrderIdsChronological.add(placed.getBody().id());
        }
        for (int i = 0; i < 3; i++) {
            ResponseEntity<OrderResponse> placed = placeMultiItemOrder(
                    List.of(new PlaceOrderRequest.OrderItemRequest(p1.id(), 1)),
                    "bob-hist-" + i,
                    bob.accessToken()
            );
            assertThat(placed.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        }

        // Invalid paging parameters return 400 ApiError
        assertBadOrderHistoryQuery("page=-1&size=10", alice.accessToken());
        assertBadOrderHistoryQuery("page=0&size=0", alice.accessToken());
        assertBadOrderHistoryQuery("page=0&size=101", alice.accessToken());
        assertBadOrderHistoryQuery("page=101&size=100", alice.accessToken());
        assertBadOrderHistoryQuery("page=2147483647&size=10", alice.accessToken());

        Statistics statistics = entityManagerFactory.unwrap(SessionFactory.class).getStatistics();

        statistics.clear();
        ResponseEntity<OrderPageResponse> pageSize5 = restTemplate.exchange(
                baseUrl() + "/api/v1/orders?page=0&size=5",
                HttpMethod.GET,
                new HttpEntity<>(bearerHeaders(alice.accessToken())),
                OrderPageResponse.class
        );
        long queriesForSize5 = statistics.getPrepareStatementCount();

        assertThat(pageSize5.getStatusCode()).isEqualTo(HttpStatus.OK);
        OrderPageResponse body5 = pageSize5.getBody();
        assertThat(body5).isNotNull();
        assertThat(body5.items()).hasSize(5);
        assertThat(body5.totalElements()).isEqualTo(12);
        assertThat(body5.totalPages()).isEqualTo(3);
        assertThat(body5.hasNext()).isTrue();
        assertThat(body5.hasPrevious()).isFalse();

        statistics.clear();
        ResponseEntity<OrderPageResponse> pageSize10 = restTemplate.exchange(
                baseUrl() + "/api/v1/orders?page=0&size=10",
                HttpMethod.GET,
                new HttpEntity<>(bearerHeaders(alice.accessToken())),
                OrderPageResponse.class
        );
        long queriesForSize10 = statistics.getPrepareStatementCount();

        assertThat(pageSize10.getStatusCode()).isEqualTo(HttpStatus.OK);
        OrderPageResponse body10 = pageSize10.getBody();
        assertThat(body10).isNotNull();
        assertThat(body10.items()).hasSize(10);
        assertThat(queriesForSize5).isBetween(1L, 3L);
        assertThat(queriesForSize10).isEqualTo(queriesForSize5);

        // Verify ownership, newest-first order, and multi-item payload population
        for (int i = 0; i < body10.items().size(); i++) {
            OrderResponse item = body10.items().get(i);
            assertThat(item.userId()).isEqualTo(alice.user().id());
            assertThat(item.items()).hasSize(2);
            if (i > 0) {
                OrderResponse prev = body10.items().get(i - 1);
                assertThat(item.createdAt()).isBeforeOrEqualTo(prev.createdAt());
            }
        }
        assertThat(body10.items().get(0).id())
                .isEqualTo(aliceOrderIdsChronological.get(aliceOrderIdsChronological.size() - 1));

        // Second page gets the remaining 2 oldest orders of Alice
        ResponseEntity<OrderPageResponse> page2 = restTemplate.exchange(
                baseUrl() + "/api/v1/orders?page=1&size=10",
                HttpMethod.GET,
                new HttpEntity<>(bearerHeaders(alice.accessToken())),
                OrderPageResponse.class
        );
        assertThat(page2.getBody().items()).hasSize(2);
        assertThat(page2.getBody().hasNext()).isFalse();
        assertThat(page2.getBody().hasPrevious()).isTrue();
    }

    @Test
    void flashSaleCreationSecurityValidationAndOverlapRules() throws Exception {
        String adminToken = loginAsAdmin();
        String customerToken = registerAndLoginCustomer("sale-sec@dibskart.test", "StrongPass123!").accessToken();
        ProductResponse product = createProduct("P5C-SALE-SEC", "Flash Camera", 10_000L, adminToken);
        addStock(product.id(), 50, adminToken);

        Instant now = Instant.now();
        CreateFlashSaleRequest validReq = new CreateFlashSaleRequest(
                product.id(),
                6_000L,
                now.plusSeconds(30),
                now.plusSeconds(90),
                20,
                2
        );

        // Unauthenticated -> 401; Customer -> 403
        ResponseEntity<ApiError> unauthCreate = restTemplate.postForEntity(
                baseUrl() + "/api/v1/flash-sales",
                validReq,
                ApiError.class
        );
        assertThat(unauthCreate.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);

        ResponseEntity<ApiError> custCreate = restTemplate.exchange(
                baseUrl() + "/api/v1/flash-sales",
                HttpMethod.POST,
                new HttpEntity<>(validReq, jsonBearerHeaders(customerToken)),
                ApiError.class
        );
        assertThat(custCreate.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);

        // Unknown product -> 404
        ResponseEntity<ApiError> unknownProd = restTemplate.exchange(
                baseUrl() + "/api/v1/flash-sales",
                HttpMethod.POST,
                new HttpEntity<>(new CreateFlashSaleRequest(
                        UUID.randomUUID(), 5_000L, now.plusSeconds(10), now.plusSeconds(60), 10, 2
                ), jsonBearerHeaders(adminToken)),
                ApiError.class
        );
        assertThat(unknownProd.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);

        // Sale price equal to or above normal price -> 400
        ResponseEntity<ApiError> equalPrice = restTemplate.exchange(
                baseUrl() + "/api/v1/flash-sales",
                HttpMethod.POST,
                new HttpEntity<>(new CreateFlashSaleRequest(
                        product.id(), 10_000L, now.plusSeconds(10), now.plusSeconds(60), 10, 2
                ), jsonBearerHeaders(adminToken)),
                ApiError.class
        );
        assertThat(equalPrice.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(equalPrice.getBody().code()).isEqualTo("INVALID_FLASH_SALE");

        // Already ended sale -> 400
        ResponseEntity<ApiError> alreadyEnded = restTemplate.exchange(
                baseUrl() + "/api/v1/flash-sales",
                HttpMethod.POST,
                new HttpEntity<>(new CreateFlashSaleRequest(
                        product.id(), 5_000L, now.minusSeconds(120), now.minusSeconds(10), 10, 2
                ), jsonBearerHeaders(adminToken)),
                ApiError.class
        );
        assertThat(alreadyEnded.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(alreadyEnded.getBody().code()).isEqualTo("INVALID_FLASH_SALE");

        // Create active sale [now - 10s, now + 30s) and adjacent upcoming sale [now + 30s, now + 90s)
        Instant boundary = now.plusSeconds(30);
        ResponseEntity<FlashSaleResponse> activeRes = restTemplate.exchange(
                baseUrl() + "/api/v1/flash-sales",
                HttpMethod.POST,
                new HttpEntity<>(new CreateFlashSaleRequest(
                        product.id(), 6_000L, now.minusSeconds(10), boundary, 15, 2
                ), jsonBearerHeaders(adminToken)),
                FlashSaleResponse.class
        );
        assertThat(activeRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(activeRes.getBody().status()).isEqualTo(FlashSaleStatus.ACTIVE);

        ResponseEntity<FlashSaleResponse> upcomingRes = restTemplate.exchange(
                baseUrl() + "/api/v1/flash-sales",
                HttpMethod.POST,
                new HttpEntity<>(new CreateFlashSaleRequest(
                        product.id(), 7_000L, boundary, boundary.plusSeconds(60), 15, 2
                ), jsonBearerHeaders(adminToken)),
                FlashSaleResponse.class
        );
        assertThat(upcomingRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(upcomingRes.getBody().status()).isEqualTo(FlashSaleStatus.UPCOMING);

        // Overlapping window -> 409 FLASH_SALE_OVERLAP
        ResponseEntity<ApiError> overlapRes = restTemplate.exchange(
                baseUrl() + "/api/v1/flash-sales",
                HttpMethod.POST,
                new HttpEntity<>(new CreateFlashSaleRequest(
                        product.id(), 5_500L, boundary.minusSeconds(5), boundary.plusSeconds(10), 10, 2
                ), jsonBearerHeaders(adminToken)),
                ApiError.class
        );
        assertThat(overlapRes.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(overlapRes.getBody().code()).isEqualTo("FLASH_SALE_OVERLAP");

        // Public GET /api/v1/flash-sales lists both active and upcoming in startsAt order without auth
        ResponseEntity<FlashSalePageResponse> publicList = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/flash-sales"),
                FlashSalePageResponse.class
        );
        assertThat(publicList.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(publicList.getBody().items()).hasSize(2);
        assertThat(publicList.getBody().items().get(0).id()).isEqualTo(activeRes.getBody().id());
        assertThat(publicList.getBody().items().get(0).status()).isEqualTo(FlashSaleStatus.ACTIVE);
        assertThat(publicList.getBody().items().get(1).id()).isEqualTo(upcomingRes.getBody().id());
        assertThat(publicList.getBody().items().get(1).status()).isEqualTo(FlashSaleStatus.UPCOMING);

        // Also test concurrent overlapping creates on another product
        ProductResponse concProd = createProduct("P5C-CONC-OVLP", "Race Sale Prod", 8_000L, adminToken);
        CreateFlashSaleRequest raceReq = new CreateFlashSaleRequest(
                concProd.id(), 4_000L, now.plusSeconds(5), now.plusSeconds(60), 10, 2
        );
        CountDownLatch ready = new CountDownLatch(2);
        CountDownLatch go = new CountDownLatch(1);
        try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
            Callable<ResponseEntity<String>> task = () -> {
                ready.countDown();
                go.await();
                return restTemplate.exchange(
                        baseUrl() + "/api/v1/flash-sales",
                        HttpMethod.POST,
                        new HttpEntity<>(raceReq, jsonBearerHeaders(adminToken)),
                        String.class
                );
            };
            Future<ResponseEntity<String>> f1 = executor.submit(task);
            Future<ResponseEntity<String>> f2 = executor.submit(task);
            ready.await();
            go.countDown();
            List<ResponseEntity<String>> both = List.of(f1.get(), f2.get());
            assertThat(both.stream().filter(r -> r.getStatusCode() == HttpStatus.CREATED).count()).isEqualTo(1);
            List<ResponseEntity<String>> conflicts = both.stream()
                    .filter(r -> r.getStatusCode() == HttpStatus.CONFLICT)
                    .toList();
            assertThat(conflicts).hasSize(1);
            assertThat(objectMapper.readValue(conflicts.get(0).getBody(), ApiError.class).code())
                    .isEqualTo("FLASH_SALE_OVERLAP");
        }
    }

    @Test
    void saleStartAndEndBoundariesCapNoFallbackUserLimitOnFirstInsertAndIdempotentRetryAfterEnd() {
        String adminToken = loginAsAdmin();
        AuthResponse userA = registerAndLoginCustomer("bnd-a@dibskart.test", "StrongPass123!");
        AuthResponse userB = registerAndLoginCustomer("bnd-b@dibskart.test", "StrongPass123!");
        AuthResponse userC = registerAndLoginCustomer("bnd-c@dibskart.test", "StrongPass123!");

        ProductResponse product = createProduct("P5C-BND", "Boundary Headphones", 12_000L, adminToken);
        addStock(product.id(), 50, adminToken);

        // Create an UPCOMING sale: starts in 60s, ends in 180s, salePrice=5000, saleQuantity=4, perUserLimit=2
        Instant futureStart = Instant.now().plusSeconds(60);
        FlashSaleResponse sale = restTemplate.exchange(
                baseUrl() + "/api/v1/flash-sales",
                HttpMethod.POST,
                new HttpEntity<>(new CreateFlashSaleRequest(
                        product.id(), 5_000L, futureStart, futureStart.plusSeconds(120), 4, 2
                ), jsonBearerHeaders(adminToken)),
                FlashSaleResponse.class
        ).getBody();
        assertThat(sale).isNotNull();

        // 1. Before starts_at: cart and orders use normal price (12,000) and ignore perUserLimit (qty=3 succeeds)
        setCartItem(product.id(), 3, userA.accessToken());
        CartResponse preSaleCart = getCart(userA.accessToken());
        assertThat(preSaleCart.items().get(0).unitPriceCents()).isEqualTo(12_000L);

        ResponseEntity<OrderResponse> beforeStartOrder = placeMultiItemOrder(
                List.of(new PlaceOrderRequest.OrderItemRequest(product.id(), 3)),
                "before-start-key",
                userA.accessToken()
        );
        assertThat(beforeStartOrder.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(beforeStartOrder.getBody().items().get(0).unitPriceCents()).isEqualTo(12_000L);

        // 2. Activate sale via PostgreSQL clock: starts_at in past, ends_at in future
        jdbcTemplate.update(
                "UPDATE flash_sales SET starts_at = NOW() - INTERVAL '5 seconds', ends_at = NOW() + INTERVAL '60 seconds' WHERE id = ?",
                sale.id()
        );

        // Cart live view now reflects sale price (5,000)
        CartResponse activeCartView = getCart(userA.accessToken());
        assertThat(activeCartView.items().get(0).unitPriceCents()).isEqualTo(5_000L);

        // First order above per_user_limit (qty=3 > perUserLimit=2) is rejected on first insert with no side effects
        ResponseEntity<ApiError> firstOverLimit = restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(new PlaceOrderRequest(
                        List.of(new PlaceOrderRequest.OrderItemRequest(product.id(), 3))
                ), orderHeaders(userA.accessToken(), "first-over-limit")),
                ApiError.class
        );
        assertThat(firstOverLimit.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(firstOverLimit.getBody().code()).isEqualTo("FLASH_SALE_USER_LIMIT_EXCEEDED");
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM flash_sale_user_purchases WHERE flash_sale_id = ?",
                Integer.class, sale.id()
        )).isZero();
        assertThat(jdbcTemplate.queryForObject(
                "SELECT reserved_quantity FROM flash_sales WHERE id = ?",
                Integer.class, sale.id()
        )).isZero();

        // User B puts qty=2 into cart, views sale price, and checks out (consumes 2 of 4 sale cap)
        setCartItem(product.id(), 2, userB.accessToken());
        ResponseEntity<OrderResponse> userBSaleCheckout = checkoutCart("cart-sale-replay", userB.accessToken());
        assertThat(userBSaleCheckout.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(userBSaleCheckout.getBody().items().get(0).unitPriceCents()).isEqualTo(5_000L);
        assertThat(userBSaleCheckout.getBody().totalPriceCents()).isEqualTo(10_000L);

        // User C buys remaining 2 units via direct POST /orders (sale cap 4/4 now exhausted)
        ResponseEntity<OrderResponse> userCSaleOrder = placeMultiItemOrder(
                List.of(new PlaceOrderRequest.OrderItemRequest(product.id(), 2)),
                "direct-sale-replay",
                userC.accessToken()
        );
        assertThat(userCSaleOrder.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(userCSaleOrder.getBody().items().get(0).unitPriceCents()).isEqualTo(5_000L);

        // Sale cap is used up while 43 units remain in normal inventory: must reject, NOT fall back to 12,000!
        ResponseEntity<ApiError> soldOutRes = restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(new PlaceOrderRequest(
                        List.of(new PlaceOrderRequest.OrderItemRequest(product.id(), 1))
                ), orderHeaders(userA.accessToken(), "sold-out-no-fallback")),
                ApiError.class
        );
        assertThat(soldOutRes.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(soldOutRes.getBody().code()).isEqualTo("FLASH_SALE_SOLD_OUT");
        assertThat(jdbcTemplate.queryForObject(
                "SELECT available_quantity FROM inventory WHERE product_id = ?",
                Integer.class, product.id()
        )).isEqualTo(43);

        // 3. End sale via PostgreSQL clock (ends_at <= NOW()).
        // User A still had qty=3 in cart (which previously showed 5,000) -> checkout now fixes price at normal 12,000!
        jdbcTemplate.update(
                "UPDATE flash_sales SET ends_at = NOW() - INTERVAL '1 second' WHERE id = ?",
                sale.id()
        );

        ResponseEntity<OrderResponse> postSaleCartCheckout = checkoutCart("post-sale-cart-key", userA.accessToken());
        assertThat(postSaleCartCheckout.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(postSaleCartCheckout.getBody().items().get(0).unitPriceCents()).isEqualTo(12_000L);
        assertThat(postSaleCartCheckout.getBody().totalPriceCents()).isEqualTo(36_000L);

        // Ended sale also disappears from public GET /api/v1/flash-sales
        ResponseEntity<FlashSalePageResponse> afterEndList = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/flash-sales"),
                FlashSalePageResponse.class
        );
        assertThat(afterEndList.getBody().items()).isEmpty();

        // Idempotent retries after the sale ends still return 200 OK with the original sale price!
        ResponseEntity<OrderResponse> cartReplayAfterEnd = checkoutCart("cart-sale-replay", userB.accessToken());
        assertThat(cartReplayAfterEnd.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(cartReplayAfterEnd.getBody().id()).isEqualTo(userBSaleCheckout.getBody().id());
        assertThat(cartReplayAfterEnd.getBody().totalPriceCents()).isEqualTo(10_000L);

        ResponseEntity<OrderResponse> directReplayAfterEnd = placeMultiItemOrder(
                List.of(new PlaceOrderRequest.OrderItemRequest(product.id(), 2)),
                "direct-sale-replay",
                userC.accessToken()
        );
        assertThat(directReplayAfterEnd.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(directReplayAfterEnd.getBody().id()).isEqualTo(userCSaleOrder.getBody().id());
        assertThat(directReplayAfterEnd.getBody().totalPriceCents()).isEqualTo(10_000L);
    }

    @Test
    void fiveHundredDistinctConcurrentBuyersDuringFlashSaleProduceExactCapAndInventory() throws Exception {
        String adminToken = loginAsAdmin();
        ProductResponse product = createProduct("P5C-500-BUYERS", "Flash Flagship", 10_000L, adminToken);
        addStock(product.id(), 200, adminToken);

        Instant now = Instant.now();
        FlashSaleResponse sale = restTemplate.exchange(
                baseUrl() + "/api/v1/flash-sales",
                HttpMethod.POST,
                new HttpEntity<>(new CreateFlashSaleRequest(
                        product.id(), 4_000L, now.minusSeconds(5), now.plusSeconds(120), 100, 5
                ), jsonBearerHeaders(adminToken)),
                FlashSaleResponse.class
        ).getBody();
        assertThat(sale).isNotNull();

        int buyerCount = 500;
        List<UUID> buyerIds = new ArrayList<>(buyerCount);
        List<String> tokens = new ArrayList<>(buyerCount);
        List<Object[]> batchArgs = new ArrayList<>(buyerCount);
        Timestamp sqlNow = Timestamp.from(now);
        for (int i = 0; i < buyerCount; i++) {
            UUID userId = UUID.randomUUID();
            String email = "buyer500-" + i + "@dibskart.test";
            buyerIds.add(userId);
            batchArgs.add(new Object[]{userId, email, "$2a$10$dummyhashvalueforintegrationtestonly", "CUSTOMER", sqlNow, sqlNow});
            tokens.add(issueCustomerJwt(userId, email));
        }
        jdbcTemplate.batchUpdate(
                "INSERT INTO users (id, email, password_hash, role, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?)",
                batchArgs
        );

        String payload = objectMapper.writeValueAsString(
                new PlaceOrderRequest(List.of(new PlaceOrderRequest.OrderItemRequest(product.id(), 1)))
        );
        int workerThreads = 200;
        CountDownLatch readyLatch = new CountDownLatch(workerThreads);
        CountDownLatch startLatch = new CountDownLatch(1);
        List<Future<HttpResponse<String>>> futures = new ArrayList<>(buyerCount);

        try (ExecutorService executor = Executors.newFixedThreadPool(workerThreads)) {
            for (int i = 0; i < buyerCount; i++) {
                final String token = tokens.get(i);
                final String key = "sale-500-key-" + i;
                final boolean signalReady = i < workerThreads;
                Callable<HttpResponse<String>> task = () -> {
                    HttpRequest request = HttpRequest.newBuilder()
                            .uri(URI.create("http://127.0.0.1:" + port + "/api/v1/orders"))
                            .timeout(Duration.ofSeconds(30))
                            .header("Content-Type", "application/json")
                            .header("Authorization", "Bearer " + token)
                            .header("Idempotency-Key", key)
                            .POST(HttpRequest.BodyPublishers.ofString(payload))
                            .build();
                    if (signalReady) {
                        readyLatch.countDown();
                    }
                    startLatch.await();
                    return httpClient.send(request, HttpResponse.BodyHandlers.ofString());
                };
                futures.add(executor.submit(task));
            }

            readyLatch.await();
            startLatch.countDown();

            List<HttpResponse<String>> responses = new ArrayList<>(buyerCount);
            for (Future<HttpResponse<String>> future : futures) {
                responses.add(future.get());
            }

            List<HttpResponse<String>> successes = responses.stream()
                    .filter(r -> r.statusCode() == 201)
                    .toList();
            List<HttpResponse<String>> failures = responses.stream()
                    .filter(r -> r.statusCode() != 201)
                    .toList();

            assertThat(successes).hasSize(100);
            assertThat(failures).hasSize(400);

            for (HttpResponse<String> success : successes) {
                OrderResponse order = objectMapper.readValue(success.body(), OrderResponse.class);
                assertThat(order.status()).isEqualTo(OrderStatus.PENDING_PAYMENT);
                assertThat(order.items().get(0).unitPriceCents()).isEqualTo(4_000L);
            }
            for (HttpResponse<String> failure : failures) {
                assertThat(failure.statusCode()).isEqualTo(409);
                ApiError err = objectMapper.readValue(failure.body(), ApiError.class);
                assertThat(err.code()).isEqualTo("FLASH_SALE_SOLD_OUT");
            }
        }

        assertThat(jdbcTemplate.queryForObject(
                "SELECT reserved_quantity FROM flash_sales WHERE id = ?",
                Integer.class, sale.id()
        )).isEqualTo(100);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT available_quantity FROM inventory WHERE product_id = ?",
                Integer.class, product.id()
        )).isEqualTo(100);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM order_items WHERE flash_sale_id = ?",
                Integer.class, sale.id()
        )).isEqualTo(100);
    }

    @Test
    void oneUserSendingParallelOrdersEnforcesPerUserLimitAndSameKeyRetries() throws Exception {
        String adminToken = loginAsAdmin();
        AuthResponse buyer = registerAndLoginCustomer("parallel-buyer@dibskart.test", "StrongPass123!");

        ProductResponse p1 = createProduct("P5C-PAR-USER-1", "Parallel Item 1", 10_000L, adminToken);
        addStock(p1.id(), 50, adminToken);
        Instant now = Instant.now();
        FlashSaleResponse sale1 = restTemplate.exchange(
                baseUrl() + "/api/v1/flash-sales",
                HttpMethod.POST,
                new HttpEntity<>(new CreateFlashSaleRequest(
                        p1.id(), 5_000L, now.minusSeconds(5), now.plusSeconds(120), 50, 3
                ), jsonBearerHeaders(adminToken)),
                FlashSaleResponse.class
        ).getBody();

        int distinctRequests = 20;
        String payload1 = objectMapper.writeValueAsString(
                new PlaceOrderRequest(List.of(new PlaceOrderRequest.OrderItemRequest(p1.id(), 1)))
        );
        CountDownLatch ready1 = new CountDownLatch(distinctRequests);
        CountDownLatch go1 = new CountDownLatch(1);
        List<Future<HttpResponse<String>>> futures1 = new ArrayList<>(distinctRequests);

        try (ExecutorService executor = Executors.newFixedThreadPool(distinctRequests)) {
            for (int i = 0; i < distinctRequests; i++) {
                final String key = "parallel-user-distinct-" + i;
                Callable<HttpResponse<String>> task = () -> {
                    HttpRequest req = HttpRequest.newBuilder()
                            .uri(URI.create("http://127.0.0.1:" + port + "/api/v1/orders"))
                            .timeout(Duration.ofSeconds(30))
                            .header("Content-Type", "application/json")
                            .header("Authorization", "Bearer " + buyer.accessToken())
                            .header("Idempotency-Key", key)
                            .POST(HttpRequest.BodyPublishers.ofString(payload1))
                            .build();
                    ready1.countDown();
                    go1.await();
                    return httpClient.send(req, HttpResponse.BodyHandlers.ofString());
                };
                futures1.add(executor.submit(task));
            }
            ready1.await();
            go1.countDown();

            int okCount = 0;
            int limitFailCount = 0;
            for (Future<HttpResponse<String>> f : futures1) {
                HttpResponse<String> r = f.get();
                if (r.statusCode() == 201) {
                    okCount++;
                } else {
                    assertThat(r.statusCode()).isEqualTo(409);
                    assertThat(objectMapper.readValue(r.body(), ApiError.class).code())
                            .isEqualTo("FLASH_SALE_USER_LIMIT_EXCEEDED");
                    limitFailCount++;
                }
            }
            assertThat(okCount).isEqualTo(3);
            assertThat(limitFailCount).isEqualTo(17);
        }

        assertThat(jdbcTemplate.queryForObject(
                "SELECT reserved_quantity FROM flash_sale_user_purchases WHERE flash_sale_id = ? AND user_id = ?",
                Integer.class, sale1.id(), buyer.user().id()
        )).isEqualTo(3);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT available_quantity FROM inventory WHERE product_id = ?",
                Integer.class, p1.id()
        )).isEqualTo(47);

        // Parallel retries sharing ONE idempotency key for qty=2 with perUserLimit=2 all get the single created order
        ProductResponse p2 = createProduct("P5C-PAR-USER-2", "Parallel Item 2", 10_000L, adminToken);
        addStock(p2.id(), 10, adminToken);
        FlashSaleResponse sale2 = restTemplate.exchange(
                baseUrl() + "/api/v1/flash-sales",
                HttpMethod.POST,
                new HttpEntity<>(new CreateFlashSaleRequest(
                        p2.id(), 4_000L, now.minusSeconds(5), now.plusSeconds(120), 10, 2
                ), jsonBearerHeaders(adminToken)),
                FlashSaleResponse.class
        ).getBody();

        int sameKeyCalls = 15;
        String payload2 = objectMapper.writeValueAsString(
                new PlaceOrderRequest(List.of(new PlaceOrderRequest.OrderItemRequest(p2.id(), 2)))
        );
        CountDownLatch ready2 = new CountDownLatch(sameKeyCalls);
        CountDownLatch go2 = new CountDownLatch(1);
        List<Future<HttpResponse<String>>> futures2 = new ArrayList<>(sameKeyCalls);
        try (ExecutorService executor = Executors.newFixedThreadPool(sameKeyCalls)) {
            for (int i = 0; i < sameKeyCalls; i++) {
                Callable<HttpResponse<String>> task = () -> {
                    HttpRequest req = HttpRequest.newBuilder()
                            .uri(URI.create("http://127.0.0.1:" + port + "/api/v1/orders"))
                            .timeout(Duration.ofSeconds(30))
                            .header("Content-Type", "application/json")
                            .header("Authorization", "Bearer " + buyer.accessToken())
                            .header("Idempotency-Key", "shared-parallel-limit-key")
                            .POST(HttpRequest.BodyPublishers.ofString(payload2))
                            .build();
                    ready2.countDown();
                    go2.await();
                    return httpClient.send(req, HttpResponse.BodyHandlers.ofString());
                };
                futures2.add(executor.submit(task));
            }
            ready2.await();
            go2.countDown();

            List<HttpResponse<String>> sameKeyResponses = new ArrayList<>(sameKeyCalls);
            for (Future<HttpResponse<String>> f : futures2) {
                sameKeyResponses.add(f.get());
            }
            Set<UUID> orderIds = sameKeyResponses.stream()
                    .map(r -> {
                        assertThat(r.statusCode()).isIn(200, 201);
                        try {
                            return objectMapper.readValue(r.body(), OrderResponse.class).id();
                        } catch (Exception e) {
                            throw new RuntimeException(e);
                        }
                    })
                    .collect(Collectors.toSet());
            assertThat(orderIds).hasSize(1);
        }

        assertThat(jdbcTemplate.queryForObject(
                "SELECT reserved_quantity FROM flash_sale_user_purchases WHERE flash_sale_id = ? AND user_id = ?",
                Integer.class, sale2.id(), buyer.user().id()
        )).isEqualTo(2);
    }

    private String issueCustomerJwt(UUID userId, String email) {
        SecretKeySpec key = new SecretKeySpec(TEST_JWT_SECRET.getBytes(StandardCharsets.UTF_8), "HmacSHA256");
        JwtEncoder encoder = new NimbusJwtEncoder(new ImmutableSecret<>(key));
        Instant now = Instant.now();
        JwtClaimsSet claims = JwtClaimsSet.builder()
                .issuer("dibskart")
                .subject(userId.toString())
                .claim("email", email)
                .claim("role", "CUSTOMER")
                .issuedAt(now)
                .expiresAt(now.plusSeconds(900))
                .build();
        return encoder.encode(JwtEncoderParameters.from(JwsHeader.with(MacAlgorithm.HS256).build(), claims))
                .getTokenValue();
    }

    private void assertBadOrderHistoryQuery(String query, String token) {
        ResponseEntity<ApiError> res = restTemplate.exchange(
                URI.create(baseUrl() + "/api/v1/orders?" + query),
                HttpMethod.GET,
                new HttpEntity<>(bearerHeaders(token)),
                ApiError.class
        );
        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(res.getBody()).isNotNull();
    }

    private ProductResponse createProduct(String sku, String name, long priceCents, String adminToken) {
        ResponseEntity<ProductResponse> res = restTemplate.exchange(
                baseUrl() + "/api/v1/products",
                HttpMethod.POST,
                new HttpEntity<>(new CreateProductRequest(sku, name, "Desc", priceCents, "USD"),
                        jsonBearerHeaders(adminToken)),
                ProductResponse.class
        );
        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return res.getBody();
    }

    private StockResponse addStock(UUID productId, int quantity, String adminToken) {
        ResponseEntity<StockResponse> res = restTemplate.exchange(
                baseUrl() + "/api/v1/inventory/" + productId + "/stock",
                HttpMethod.POST,
                new HttpEntity<>(new AddStockRequest(quantity), jsonBearerHeaders(adminToken)),
                StockResponse.class
        );
        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.OK);
        return res.getBody();
    }

    private ResponseEntity<OrderResponse> placeMultiItemOrder(
            List<PlaceOrderRequest.OrderItemRequest> items,
            String idempotencyKey,
            String token
    ) {
        return restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(new PlaceOrderRequest(items), orderHeaders(token, idempotencyKey)),
                OrderResponse.class
        );
    }

    private void setCartItem(UUID productId, int quantity, String token) {
        ResponseEntity<CartResponse> res = restTemplate.exchange(
                baseUrl() + "/api/v1/cart/items/" + productId,
                HttpMethod.PUT,
                new HttpEntity<>(new SetCartItemRequest(quantity), jsonBearerHeaders(token)),
                CartResponse.class
        );
        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.OK);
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

    private ResponseEntity<OrderResponse> checkoutCart(String key, String token) {
        return restTemplate.exchange(
                baseUrl() + "/api/v1/cart/checkout",
                HttpMethod.POST,
                new HttpEntity<>(orderHeaders(token, key)),
                OrderResponse.class
        );
    }

    private HttpHeaders jsonBearerHeaders(String token) {
        HttpHeaders headers = bearerHeaders(token);
        headers.setContentType(MediaType.APPLICATION_JSON);
        return headers;
    }

    private HttpHeaders orderHeaders(String token, String idempotencyKey) {
        HttpHeaders headers = jsonBearerHeaders(token);
        headers.set("Idempotency-Key", idempotencyKey);
        return headers;
    }
}

package com.dibskart;

import com.dibskart.auth.AuthResponse;
import com.dibskart.auth.LoginRequest;
import com.dibskart.auth.RegisterRequest;
import com.dibskart.auth.UserResponse;
import com.dibskart.cart.CartResponse;
import com.dibskart.cart.SetCartItemRequest;
import com.dibskart.common.error.ApiError;
import com.dibskart.inventory.AddStockRequest;
import com.dibskart.inventory.StockResponse;
import com.dibskart.order.OrderResponse;
import com.dibskart.order.PlaceOrderRequest;
import com.dibskart.product.CreateProductRequest;
import com.dibskart.product.ProductResponse;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@TestPropertySource(properties = {
        "dibskart.rate-limit.enabled=true",
        "dibskart.rate-limit.trust-forwarded-for=false",
        "dibskart.rate-limit.register.max-requests=3",
        "dibskart.rate-limit.register.window-seconds=120",
        "dibskart.rate-limit.login-ip.max-requests=5",
        "dibskart.rate-limit.login-ip.window-seconds=120",
        "dibskart.rate-limit.login-email.max-requests=2",
        "dibskart.rate-limit.login-email.window-seconds=30",
        "dibskart.rate-limit.checkout.max-requests=3",
        "dibskart.rate-limit.checkout.window-seconds=120"
})
class Phase6RedisRateLimitingIntegrationTest extends AbstractPostgresIntegrationTest {

    @Test
    void registerRateLimitIgnoresForwardedForAndResetsWhenWindowExpires() {
        for (int i = 1; i <= 3; i++) {
            HttpHeaders headers = new HttpHeaders();
            headers.setContentType(MediaType.APPLICATION_JSON);
            headers.set("X-Forwarded-For", "198.51.100." + i);
            ResponseEntity<UserResponse> res = restTemplate.postForEntity(
                    baseUrl() + "/api/v1/auth/register",
                    new HttpEntity<>(new RegisterRequest("rl-reg-" + i + "@dibskart.test", "StrongPass123!"), headers),
                    UserResponse.class
            );
            assertThat(res.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        }

        HttpHeaders fourthHeaders = new HttpHeaders();
        fourthHeaders.setContentType(MediaType.APPLICATION_JSON);
        fourthHeaders.set("X-Forwarded-For", "203.0.113.99");
        ResponseEntity<ApiError> limited = restTemplate.postForEntity(
                baseUrl() + "/api/v1/auth/register",
                new HttpEntity<>(new RegisterRequest("rl-reg-4@dibskart.test", "StrongPass123!"), fourthHeaders),
                ApiError.class
        );
        assertThat(limited.getStatusCode()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
        assertThat(limited.getBody()).isNotNull();
        assertThat(limited.getBody().code()).isEqualTo("RATE_LIMIT_EXCEEDED");
        long retryAfter = parseRetryAfterSeconds(limited.getHeaders());
        assertThat(retryAfter).isBetween(1L, 120L);

        Set<String> registerKeys = redisTemplate.keys("dibskart:rl:auth:register:ip:*");
        assertThat(registerKeys).hasSize(1);
        for (String key : registerKeys) {
            assertThat(redisTemplate.expire(key, Duration.ZERO)).isTrue();
        }

        ResponseEntity<UserResponse> afterReset = restTemplate.postForEntity(
                baseUrl() + "/api/v1/auth/register",
                new RegisterRequest("rl-reg-reset@dibskart.test", "StrongPass123!"),
                UserResponse.class
        );
        assertThat(afterReset.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    }

    @Test
    void loginRateLimitsPerEmailAndPerIpReturningLongestRetryAfterAcrossFullBuckets() {
        registerCustomer("rl-victim@dibskart.test", "StrongPass123!");
        registerCustomer("rl-other@dibskart.test", "StrongPass123!");
        registerCustomer("rl-third@dibskart.test", "StrongPass123!");

        // First 2 logins exhaust victim's per-email bucket (30s window) while leaving IP slots (5 in 120s).
        ResponseEntity<AuthResponse> login1 = restTemplate.postForEntity(
                baseUrl() + "/api/v1/auth/login",
                new LoginRequest("RL-Victim@dibskart.test", "StrongPass123!"),
                AuthResponse.class
        );
        assertThat(login1.getStatusCode()).isEqualTo(HttpStatus.OK);

        ResponseEntity<AuthResponse> login2 = restTemplate.postForEntity(
                baseUrl() + "/api/v1/auth/login",
                new LoginRequest("rl-victim@dibskart.test", "WrongPass123!"),
                AuthResponse.class
        );
        assertThat(login2.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);

        // 3rd attempt for victim is blocked by per-email bucket ONLY -> Retry-After <= 30s.
        ResponseEntity<ApiError> emailBlocked = restTemplate.postForEntity(
                baseUrl() + "/api/v1/auth/login",
                new LoginRequest("rl-victim@dibskart.test", "StrongPass123!"),
                ApiError.class
        );
        assertThat(emailBlocked.getStatusCode()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
        assertThat(emailBlocked.getBody()).isNotNull();
        assertThat(emailBlocked.getBody().code()).isEqualTo("RATE_LIMIT_EXCEEDED");
        assertThat(parseRetryAfterSeconds(emailBlocked.getHeaders())).isBetween(1L, 30L);

        // Rejected email-limited attempt does not consume IP quota (stays at 2/5).
        // Complete the remaining 3 IP slots using other accounts until login-ip reaches limit=5.
        ResponseEntity<AuthResponse> other1 = restTemplate.postForEntity(
                baseUrl() + "/api/v1/auth/login",
                new LoginRequest("rl-other@dibskart.test", "StrongPass123!"),
                AuthResponse.class
        );
        assertThat(other1.getStatusCode()).isEqualTo(HttpStatus.OK);

        ResponseEntity<AuthResponse> other2 = restTemplate.postForEntity(
                baseUrl() + "/api/v1/auth/login",
                new LoginRequest("rl-other@dibskart.test", "StrongPass123!"),
                AuthResponse.class
        );
        assertThat(other2.getStatusCode()).isEqualTo(HttpStatus.OK);

        ResponseEntity<AuthResponse> third1 = restTemplate.postForEntity(
                baseUrl() + "/api/v1/auth/login",
                new LoginRequest("rl-third@dibskart.test", "StrongPass123!"),
                AuthResponse.class
        );
        assertThat(third1.getStatusCode()).isEqualTo(HttpStatus.OK);

        // Now BOTH login-email (30s) for rl-victim and login-ip (120s) are at/over capacity.
        // Retry-After for rl-victim must return the longest wait across the full buckets (> 30s, <= 120s).
        ResponseEntity<ApiError> bothBlocked = restTemplate.postForEntity(
                baseUrl() + "/api/v1/auth/login",
                new LoginRequest("rl-victim@dibskart.test", "StrongPass123!"),
                ApiError.class
        );
        assertThat(bothBlocked.getStatusCode()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
        assertThat(bothBlocked.getBody()).isNotNull();
        assertThat(bothBlocked.getBody().code()).isEqualTo("RATE_LIMIT_EXCEEDED");
        assertThat(parseRetryAfterSeconds(bothBlocked.getHeaders())).isBetween(31L, 120L);
    }

    @Test
    void checkoutRateLimitIsPerUserSharedWithCartCheckoutAndEnforcedUnderParallelLoad() throws Exception {
        String adminToken = loginAsAdmin();
        ProductResponse product = createProduct("P6-RL-ORD", "Router", 6000L, adminToken);
        addStock(product.id(), 50, adminToken);

        AuthResponse alice = registerAndLoginCustomer("rl-alice@dibskart.test", "StrongPass123!");
        AuthResponse bob = registerAndLoginCustomer("rl-bob@dibskart.test", "StrongPass123!");

        // Unauthenticated requests fail with 401 before touching rate limiting.
        ResponseEntity<ApiError> unauthOrder = restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(
                        new PlaceOrderRequest(List.of(new PlaceOrderRequest.OrderItemRequest(product.id(), 1))),
                        idempotentHeaders(null, "p6-unauth")
                ),
                ApiError.class
        );
        assertThat(unauthOrder.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);

        // 10 parallel POST /orders for Alice against limit=3 -> exactly 3 succeed (201), 7 return 429.
        int parallelRequests = 10;
        CountDownLatch ready = new CountDownLatch(parallelRequests);
        CountDownLatch go = new CountDownLatch(1);
        ExecutorService executor = Executors.newFixedThreadPool(parallelRequests);
        List<Future<ResponseEntity<String>>> futures = new ArrayList<>();
        try {
            for (int i = 0; i < parallelRequests; i++) {
                final String key = "p6-parallel-" + i;
                futures.add(executor.submit(() -> {
                    ready.countDown();
                    assertThat(go.await(10, TimeUnit.SECONDS)).isTrue();
                    return restTemplate.exchange(
                            baseUrl() + "/api/v1/orders",
                            HttpMethod.POST,
                            new HttpEntity<>(
                                    new PlaceOrderRequest(List.of(new PlaceOrderRequest.OrderItemRequest(product.id(), 1))),
                                    idempotentHeaders(alice.accessToken(), key)
                            ),
                            String.class
                    );
                }));
            }
            assertThat(ready.await(10, TimeUnit.SECONDS)).isTrue();
            go.countDown();

            int createdCount = 0;
            int limitedCount = 0;
            for (Future<ResponseEntity<String>> future : futures) {
                ResponseEntity<String> res = future.get(15, TimeUnit.SECONDS);
                if (res.getStatusCode() == HttpStatus.CREATED) {
                    createdCount++;
                } else if (res.getStatusCode() == HttpStatus.TOO_MANY_REQUESTS) {
                    limitedCount++;
                    ApiError err = objectMapper.readValue(res.getBody(), ApiError.class);
                    assertThat(err.code()).isEqualTo("RATE_LIMIT_EXCEEDED");
                    assertThat(parseRetryAfterSeconds(res.getHeaders())).isBetween(1L, 120L);
                } else {
                    throw new AssertionError("Unexpected status: " + res.getStatusCode() + " body=" + res.getBody());
                }
            }
            assertThat(createdCount).isEqualTo(3);
            assertThat(limitedCount).isEqualTo(7);
        } finally {
            executor.shutdownNow();
        }

        // Alice's cart checkout shares the per-user checkout bucket and is also rate limited.
        putCartItem(product.id(), 1, alice.accessToken());
        ResponseEntity<ApiError> aliceCartLimited = restTemplate.exchange(
                baseUrl() + "/api/v1/cart/checkout",
                HttpMethod.POST,
                new HttpEntity<>(idempotentHeaders(alice.accessToken(), "p6-alice-cart")),
                ApiError.class
        );
        assertThat(aliceCartLimited.getStatusCode()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
        assertThat(aliceCartLimited.getBody()).isNotNull();
        assertThat(aliceCartLimited.getBody().code()).isEqualTo("RATE_LIMIT_EXCEEDED");

        // Bob has an independent per-user bucket and can check out his cart cleanly.
        putCartItem(product.id(), 1, bob.accessToken());
        ResponseEntity<OrderResponse> bobCheckout = restTemplate.exchange(
                baseUrl() + "/api/v1/cart/checkout",
                HttpMethod.POST,
                new HttpEntity<>(idempotentHeaders(bob.accessToken(), "p6-bob-cart")),
                OrderResponse.class
        );
        assertThat(bobCheckout.getStatusCode()).isEqualTo(HttpStatus.CREATED);

        // Expire Alice's checkout window and verify she can place an order again.
        String aliceCheckoutKey = "dibskart:rl:checkout:user:" + alice.user().id();
        assertThat(redisTemplate.expire(aliceCheckoutKey, Duration.ZERO)).isTrue();
        ResponseEntity<OrderResponse> aliceAfterReset = restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(
                        new PlaceOrderRequest(List.of(new PlaceOrderRequest.OrderItemRequest(product.id(), 1))),
                        idempotentHeaders(alice.accessToken(), "p6-alice-after-reset")
                ),
                OrderResponse.class
        );
        assertThat(aliceAfterReset.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    }

    private long parseRetryAfterSeconds(HttpHeaders headers) {
        String header = headers.getFirst(HttpHeaders.RETRY_AFTER);
        assertThat(header).isNotBlank();
        return Long.parseLong(header);
    }

    private void registerCustomer(String email, String password) {
        ResponseEntity<UserResponse> res = restTemplate.postForEntity(
                baseUrl() + "/api/v1/auth/register",
                new RegisterRequest(email, password),
                UserResponse.class
        );
        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    }

    private ProductResponse createProduct(String sku, String name, long priceCents, String adminToken) {
        ResponseEntity<ProductResponse> res = restTemplate.exchange(
                baseUrl() + "/api/v1/products",
                HttpMethod.POST,
                new HttpEntity<>(new CreateProductRequest(sku, name, "Desc", priceCents, "USD"), bearerHeaders(adminToken)),
                ProductResponse.class
        );
        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(res.getBody()).isNotNull();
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
        assertThat(res.getBody()).isNotNull();
        return res.getBody();
    }

    private void putCartItem(UUID productId, int quantity, String token) {
        ResponseEntity<CartResponse> res = restTemplate.exchange(
                baseUrl() + "/api/v1/cart/items/" + productId,
                HttpMethod.PUT,
                new HttpEntity<>(new SetCartItemRequest(quantity), bearerHeaders(token)),
                CartResponse.class
        );
        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.OK);
    }

    private HttpHeaders idempotentHeaders(String token, String idempotencyKey) {
        HttpHeaders headers = token == null ? new HttpHeaders() : bearerHeaders(token);
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("Idempotency-Key", idempotencyKey);
        return headers;
    }
}

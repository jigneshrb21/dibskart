package com.dibskart;

import com.dibskart.auth.AuthResponse;
import com.dibskart.auth.LoginRequest;
import com.dibskart.auth.RegisterRequest;
import com.dibskart.auth.UserResponse;
import com.dibskart.cart.CartResponse;
import com.dibskart.cart.SetCartItemRequest;
import com.dibskart.catalog.CatalogProductResponse;
import com.dibskart.catalog.ProductPageResponse;
import com.dibskart.inventory.AddStockRequest;
import com.dibskart.inventory.StockResponse;
import com.dibskart.order.OrderResponse;
import com.dibskart.order.PlaceOrderRequest;
import com.dibskart.product.CreateProductRequest;
import com.dibskart.product.ProductResponse;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.net.URI;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@ExtendWith(OutputCaptureExtension.class)
class Phase6RedisUnavailableIntegrationTest {

    private static final String TEST_JWT_SECRET =
            "dibskart-phase6-redis-down-test-secret-key-at-least-32-bytes";
    private static final String TEST_ADMIN_EMAIL = "admin-down@dibskart.test";
    private static final String TEST_ADMIN_PASSWORD = "AdminDownPass123!";

    static final PostgreSQLContainer<?> DEDICATED_POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16-alpine"))
                    .withDatabaseName("dibskart_redis_down")
                    .withUsername("dibskart")
                    .withPassword("dibskart");

    static final GenericContainer<?> DEDICATED_REDIS =
            new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine"))
                    .withExposedPorts(6379);

    static {
        DEDICATED_POSTGRES.start();
        DEDICATED_REDIS.start();
    }

    @LocalServerPort
    private int port;

    @Autowired
    private TestRestTemplate restTemplate;

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", DEDICATED_POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", DEDICATED_POSTGRES::getUsername);
        registry.add("spring.datasource.password", DEDICATED_POSTGRES::getPassword);
        registry.add("spring.data.redis.host", DEDICATED_REDIS::getHost);
        registry.add("spring.data.redis.port", () -> DEDICATED_REDIS.getMappedPort(6379));
        registry.add("spring.data.redis.timeout", () -> "300ms");
        registry.add("spring.data.redis.connect-timeout", () -> "300ms");
        registry.add("dibskart.security.jwt.secret", () -> TEST_JWT_SECRET);
        registry.add("dibskart.security.bootstrap-admin.email", () -> TEST_ADMIN_EMAIL);
        registry.add("dibskart.security.bootstrap-admin.password", () -> TEST_ADMIN_PASSWORD);
        registry.add("dibskart.cache.catalog.enabled", () -> "true");
        registry.add("dibskart.cache.catalog.ttl-seconds", () -> "60");
        registry.add("dibskart.rate-limit.enabled", () -> "true");
        registry.add("dibskart.rate-limit.register.max-requests", () -> "1");
        registry.add("dibskart.rate-limit.login-ip.max-requests", () -> "1");
        registry.add("dibskart.rate-limit.login-email.max-requests", () -> "1");
        registry.add("dibskart.rate-limit.checkout.max-requests", () -> "1");
        registry.add("dibskart.outbox.scheduler-enabled", () -> "false");
        registry.add("dibskart.payment.expiry-poll-interval-ms", () -> "600000");
        registry.add("dibskart.payment.recovery-poll-interval-ms", () -> "600000");
        registry.add("spring.kafka.listener.auto-startup", () -> "false");
        registry.add("spring.kafka.admin.auto-create", () -> "false");
        registry.add("management.server.port", () -> "0");
        registry.add("dibskart.metrics.schedulers-enabled", () -> "false");
    }

    @AfterAll
    static void stopDedicatedContainers() {
        if (DEDICATED_REDIS.isRunning()) {
            DEDICATED_REDIS.stop();
        }
        if (DEDICATED_POSTGRES.isRunning()) {
            DEDICATED_POSTGRES.stop();
        }
    }

    @Test
    void appDegradesGracefullyWhenDedicatedRedisStops(CapturedOutput output) {
        String baseUrl = "http://localhost:" + port;

        // Warm connection while dedicated Redis is up.
        ResponseEntity<ProductPageResponse> warmList = restTemplate.getForEntity(
                URI.create(baseUrl + "/api/v1/products"),
                ProductPageResponse.class
        );
        assertThat(warmList.getStatusCode()).isEqualTo(HttpStatus.OK);

        // Stop ONLY this test's dedicated Redis container.
        DEDICATED_REDIS.stop();

        // Login still works cleanly (even past limit=1 because rate limiter fails open).
        ResponseEntity<AuthResponse> adminLogin1 = restTemplate.postForEntity(
                baseUrl + "/api/v1/auth/login",
                new LoginRequest(TEST_ADMIN_EMAIL, TEST_ADMIN_PASSWORD),
                AuthResponse.class
        );
        ResponseEntity<AuthResponse> adminLogin2 = restTemplate.postForEntity(
                baseUrl + "/api/v1/auth/login",
                new LoginRequest(TEST_ADMIN_EMAIL, TEST_ADMIN_PASSWORD),
                AuthResponse.class
        );
        assertThat(adminLogin1.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(adminLogin2.getStatusCode()).isEqualTo(HttpStatus.OK);
        String adminToken = adminLogin1.getBody().accessToken();

        // Admin product creation & stock addition succeed even though AFTER_COMMIT cache eviction cannot reach Redis.
        ResponseEntity<ProductResponse> createdProduct = restTemplate.exchange(
                baseUrl + "/api/v1/products",
                HttpMethod.POST,
                new HttpEntity<>(
                        new CreateProductRequest("P6-DOWN-01", "Fallback Webcam", "Works offline", 8900L, "USD"),
                        bearerHeaders(adminToken)
                ),
                ProductResponse.class
        );
        assertThat(createdProduct.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        UUID productId = createdProduct.getBody().id();

        ResponseEntity<StockResponse> addedStock = restTemplate.exchange(
                baseUrl + "/api/v1/inventory/" + productId + "/stock",
                HttpMethod.POST,
                new HttpEntity<>(new AddStockRequest(10), bearerHeaders(adminToken)),
                StockResponse.class
        );
        assertThat(addedStock.getStatusCode()).isEqualTo(HttpStatus.OK);

        // Public catalog reads fall back to PostgreSQL cleanly.
        ResponseEntity<ProductPageResponse> fallbackList = restTemplate.getForEntity(
                URI.create(baseUrl + "/api/v1/products"),
                ProductPageResponse.class
        );
        assertThat(fallbackList.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(fallbackList.getBody()).isNotNull();
        assertThat(fallbackList.getBody().items()).hasSize(1);
        assertThat(fallbackList.getBody().items().get(0).id()).isEqualTo(productId);
        assertThat(fallbackList.getBody().items().get(0).inStock()).isTrue();

        ResponseEntity<CatalogProductResponse> fallbackDetail = restTemplate.getForEntity(
                URI.create(baseUrl + "/api/v1/products/" + productId),
                CatalogProductResponse.class
        );
        assertThat(fallbackDetail.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(fallbackDetail.getBody()).isNotNull();
        assertThat(fallbackDetail.getBody().inStock()).isTrue();

        // Multiple registrations (> limit=1) and checkouts (> limit=1) fail open when Redis is down.
        ResponseEntity<UserResponse> reg1 = restTemplate.postForEntity(
                baseUrl + "/api/v1/auth/register",
                new RegisterRequest("down-cust-1@dibskart.test", "StrongPass123!"),
                UserResponse.class
        );
        ResponseEntity<UserResponse> reg2 = restTemplate.postForEntity(
                baseUrl + "/api/v1/auth/register",
                new RegisterRequest("down-cust-2@dibskart.test", "StrongPass123!"),
                UserResponse.class
        );
        assertThat(reg1.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(reg2.getStatusCode()).isEqualTo(HttpStatus.CREATED);

        String custToken = restTemplate.postForEntity(
                baseUrl + "/api/v1/auth/login",
                new LoginRequest("down-cust-1@dibskart.test", "StrongPass123!"),
                AuthResponse.class
        ).getBody().accessToken();

        ResponseEntity<OrderResponse> order1 = restTemplate.exchange(
                baseUrl + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(
                        new PlaceOrderRequest(List.of(new PlaceOrderRequest.OrderItemRequest(productId, 1))),
                        idempotentHeaders(custToken, "down-ord-1")
                ),
                OrderResponse.class
        );
        ResponseEntity<OrderResponse> order2 = restTemplate.exchange(
                baseUrl + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(
                        new PlaceOrderRequest(List.of(new PlaceOrderRequest.OrderItemRequest(productId, 1))),
                        idempotentHeaders(custToken, "down-ord-2")
                ),
                OrderResponse.class
        );
        assertThat(order1.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(order2.getStatusCode()).isEqualTo(HttpStatus.CREATED);

        ResponseEntity<CartResponse> putCart = restTemplate.exchange(
                baseUrl + "/api/v1/cart/items/" + productId,
                HttpMethod.PUT,
                new HttpEntity<>(new SetCartItemRequest(1), bearerHeaders(custToken)),
                CartResponse.class
        );
        assertThat(putCart.getStatusCode()).isEqualTo(HttpStatus.OK);

        ResponseEntity<OrderResponse> cartCheckout = restTemplate.exchange(
                baseUrl + "/api/v1/cart/checkout",
                HttpMethod.POST,
                new HttpEntity<>(idempotentHeaders(custToken, "down-cart-3")),
                OrderResponse.class
        );
        assertThat(cartCheckout.getStatusCode()).isEqualTo(HttpStatus.CREATED);

        // Both catalog cache and rate limiter must log warnings on fallback.
        String logs = output.getOut() + output.getErr();
        assertThat(logs).contains("WARN");
        assertThat(logs).contains("Redis catalog cache eviction failed");
        assertThat(logs).contains("bypassing cache");
        assertThat(logs).contains("Redis rate limiter unavailable");
        assertThat(logs).contains("allowing request");
    }

    private HttpHeaders bearerHeaders(String token) {
        HttpHeaders headers = new HttpHeaders();
        headers.setBearerAuth(token);
        headers.setContentType(MediaType.APPLICATION_JSON);
        return headers;
    }

    private HttpHeaders idempotentHeaders(String token, String idempotencyKey) {
        HttpHeaders headers = bearerHeaders(token);
        headers.set("Idempotency-Key", idempotencyKey);
        return headers;
    }
}

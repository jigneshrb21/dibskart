package com.dibskart;

import com.dibskart.auth.AuthResponse;
import com.dibskart.auth.LoginRequest;
import com.dibskart.auth.RegisterRequest;
import com.dibskart.auth.UserResponse;
import com.dibskart.auth.UserRole;
import com.dibskart.common.error.ApiError;
import com.dibskart.inventory.AddStockRequest;
import com.dibskart.inventory.StockResponse;
import com.dibskart.order.OrderResponse;
import com.dibskart.order.OrderStatus;
import com.dibskart.order.PlaceOrderRequest;
import com.dibskart.product.CreateProductRequest;
import com.dibskart.product.ProductResponse;
import com.nimbusds.jose.jwk.source.ImmutableSecret;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessException;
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

import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class Phase4AuthIntegrationTest extends AbstractPostgresIntegrationTest {

    @Test
    void missingExpiredTamperedWrongIssuerAndMissingExpiryTokensReturn401ApiError() {
        String adminToken = loginAsAdmin();
        ProductResponse product = createProduct("P4-AUTH-401", 1000L, adminToken);
        AuthResponse customer = registerAndLoginCustomer("auth-401@dibskart.test", "StrongPass123!");

        // 1. Missing Authorization header on protected endpoints
        ResponseEntity<ApiError> missingOnProduct = restTemplate.postForEntity(
                baseUrl() + "/api/v1/products",
                new CreateProductRequest("NO-AUTH", "No Auth", "Desc", 500L, "USD"),
                ApiError.class
        );
        assertUnauthorizedApiError(missingOnProduct, "/api/v1/products");

        ResponseEntity<ApiError> missingOnStock = restTemplate.postForEntity(
                baseUrl() + "/api/v1/inventory/" + product.id() + "/stock",
                new AddStockRequest(5),
                ApiError.class
        );
        assertUnauthorizedApiError(missingOnStock, "/api/v1/inventory/" + product.id() + "/stock");

        HttpHeaders noAuthOrderHeaders = new HttpHeaders();
        noAuthOrderHeaders.setContentType(MediaType.APPLICATION_JSON);
        noAuthOrderHeaders.set("Idempotency-Key", "no-auth-key");
        ResponseEntity<ApiError> missingOnOrder = restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(new PlaceOrderRequest(
                        List.of(new PlaceOrderRequest.OrderItemRequest(product.id(), 1))
                ), noAuthOrderHeaders),
                ApiError.class
        );
        assertUnauthorizedApiError(missingOnOrder, "/api/v1/orders");

        ResponseEntity<ApiError> missingOnGetOrder = restTemplate.getForEntity(
                baseUrl() + "/api/v1/orders/" + UUID.randomUUID(),
                ApiError.class
        );
        assertThat(missingOnGetOrder.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        assertThat(missingOnGetOrder.getBody()).isNotNull();
        assertThat(missingOnGetOrder.getBody().code()).isEqualTo("UNAUTHORIZED");

        // 2. Expired token
        Instant now = Instant.now();
        String expiredToken = encodeJwt(
                TEST_JWT_SECRET,
                JwtClaimsSet.builder()
                        .issuer("dibskart")
                        .issuedAt(now.minusSeconds(120))
                        .expiresAt(now.minusSeconds(60))
                        .subject(customer.user().id().toString())
                        .claim("role", "CUSTOMER")
                        .build()
        );
        ResponseEntity<ApiError> expiredRes = restTemplate.exchange(
                baseUrl() + "/api/v1/orders/" + UUID.randomUUID(),
                HttpMethod.GET,
                new HttpEntity<>(bearerHeaders(expiredToken)),
                ApiError.class
        );
        assertThat(expiredRes.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        assertThat(expiredRes.getBody().code()).isEqualTo("UNAUTHORIZED");

        // 3. Tampered signature / wrong signing key
        String realToken = customer.accessToken();
        String tamperedToken = realToken.substring(0, realToken.length() - 2)
                + (realToken.endsWith("AA") ? "BB" : "AA");
        ResponseEntity<ApiError> tamperedRes = restTemplate.exchange(
                baseUrl() + "/api/v1/orders/" + UUID.randomUUID(),
                HttpMethod.GET,
                new HttpEntity<>(bearerHeaders(tamperedToken)),
                ApiError.class
        );
        assertThat(tamperedRes.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        assertThat(tamperedRes.getBody().code()).isEqualTo("UNAUTHORIZED");

        // 4. Wrong issuer
        String wrongIssuerToken = encodeJwt(
                TEST_JWT_SECRET,
                JwtClaimsSet.builder()
                        .issuer("wrong-issuer")
                        .issuedAt(now)
                        .expiresAt(now.plusSeconds(300))
                        .subject(customer.user().id().toString())
                        .claim("role", "CUSTOMER")
                        .build()
        );
        ResponseEntity<ApiError> wrongIssuerRes = restTemplate.exchange(
                baseUrl() + "/api/v1/orders/" + UUID.randomUUID(),
                HttpMethod.GET,
                new HttpEntity<>(bearerHeaders(wrongIssuerToken)),
                ApiError.class
        );
        assertThat(wrongIssuerRes.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        assertThat(wrongIssuerRes.getBody().code()).isEqualTo("UNAUTHORIZED");

        // 5. Missing expiry claim (no exp)
        String noExpiryToken = encodeJwt(
                TEST_JWT_SECRET,
                JwtClaimsSet.builder()
                        .issuer("dibskart")
                        .issuedAt(now)
                        .subject(customer.user().id().toString())
                        .claim("role", "CUSTOMER")
                        .build()
        );
        ResponseEntity<ApiError> noExpiryRes = restTemplate.exchange(
                baseUrl() + "/api/v1/orders/" + UUID.randomUUID(),
                HttpMethod.GET,
                new HttpEntity<>(bearerHeaders(noExpiryToken)),
                ApiError.class
        );
        assertThat(noExpiryRes.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        assertThat(noExpiryRes.getBody().code()).isEqualTo("UNAUTHORIZED");
    }

    @Test
    void customerCallingAdminApisReturns403ApiError() {
        String adminToken = loginAsAdmin();
        ProductResponse product = createProduct("P4-ADMIN-ONLY", 2000L, adminToken);
        String customerToken = registerAndLoginCustomer("cust-403@dibskart.test", "StrongPass123!").accessToken();

        ResponseEntity<ApiError> createProdForbidden = restTemplate.exchange(
                baseUrl() + "/api/v1/products",
                HttpMethod.POST,
                new HttpEntity<>(new CreateProductRequest("CUST-SKU", "Forbidden", "Desc", 1000L, "USD"),
                        bearerHeaders(customerToken)),
                ApiError.class
        );
        assertThat(createProdForbidden.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
        assertThat(createProdForbidden.getBody()).isNotNull();
        assertThat(createProdForbidden.getBody().status()).isEqualTo(403);
        assertThat(createProdForbidden.getBody().code()).isEqualTo("FORBIDDEN");
        assertThat(createProdForbidden.getBody().path()).isEqualTo("/api/v1/products");

        ResponseEntity<ApiError> addStockForbidden = restTemplate.exchange(
                baseUrl() + "/api/v1/inventory/" + product.id() + "/stock",
                HttpMethod.POST,
                new HttpEntity<>(new AddStockRequest(10), bearerHeaders(customerToken)),
                ApiError.class
        );
        assertThat(addStockForbidden.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
        assertThat(addStockForbidden.getBody()).isNotNull();
        assertThat(addStockForbidden.getBody().status()).isEqualTo(403);
        assertThat(addStockForbidden.getBody().code()).isEqualTo("FORBIDDEN");
        assertThat(addStockForbidden.getBody().path()).isEqualTo("/api/v1/inventory/" + product.id() + "/stock");
    }

    @Test
    void customerCannotReadAnotherCustomersOrderAndSpoofedUserIdIsIgnored() {
        String adminToken = loginAsAdmin();
        ProductResponse product = createProduct("P4-OWNERSHIP", 1500L, adminToken);
        addStock(product.id(), 10, adminToken);

        AuthResponse alice = registerAndLoginCustomer("alice@dibskart.test", "StrongPass123!");
        AuthResponse bob = registerAndLoginCustomer("bob@dibskart.test", "StrongPass123!");

        // Even if the client injects Bob's userId into the JSON payload, order belongs to Alice (token subject).
        HttpHeaders headers = bearerHeaders(alice.accessToken());
        headers.set("Idempotency-Key", "alice-order-key");
        Map<String, Object> spoofedPayload = Map.of(
                "items", List.of(Map.of("productId", product.id(), "quantity", 2)),
                "userId", bob.user().id()
        );
        ResponseEntity<OrderResponse> createdRes = restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(spoofedPayload, headers),
                OrderResponse.class
        );
        assertThat(createdRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        OrderResponse order = createdRes.getBody();
        assertThat(order).isNotNull();
        assertThat(order.userId()).isEqualTo(alice.user().id());

        ResponseEntity<OrderResponse> aliceGet = restTemplate.exchange(
                baseUrl() + "/api/v1/orders/" + order.id(),
                HttpMethod.GET,
                new HttpEntity<>(bearerHeaders(alice.accessToken())),
                OrderResponse.class
        );
        assertThat(aliceGet.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(aliceGet.getBody().id()).isEqualTo(order.id());

        ResponseEntity<ApiError> bobGet = restTemplate.exchange(
                baseUrl() + "/api/v1/orders/" + order.id(),
                HttpMethod.GET,
                new HttpEntity<>(bearerHeaders(bob.accessToken())),
                ApiError.class
        );
        assertThat(bobGet.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(bobGet.getBody()).isNotNull();
        assertThat(bobGet.getBody().code()).isEqualTo("ORDER_NOT_FOUND");
    }

    @Test
    void twoUsersWithSameIdempotencyKeyGetTwoOrdersWhileSameUserRetryGetsOneOrder() {
        String adminToken = loginAsAdmin();
        ProductResponse product = createProduct("P4-PER-USER-IDEM", 1000L, adminToken);
        addStock(product.id(), 10, adminToken);

        AuthResponse alice = registerAndLoginCustomer("idem-alice@dibskart.test", "StrongPass123!");
        AuthResponse bob = registerAndLoginCustomer("idem-bob@dibskart.test", "StrongPass123!");
        String sharedKey = "shared-checkout-key";

        ResponseEntity<OrderResponse> aliceFirst = placeOrder(product.id(), 2, sharedKey, alice.accessToken());
        ResponseEntity<OrderResponse> bobFirst = placeOrder(product.id(), 3, sharedKey, bob.accessToken());

        assertThat(aliceFirst.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(bobFirst.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(aliceFirst.getBody().id()).isNotEqualTo(bobFirst.getBody().id());
        assertThat(aliceFirst.getBody().userId()).isEqualTo(alice.user().id());
        assertThat(bobFirst.getBody().userId()).isEqualTo(bob.user().id());

        // Same user retrying with same key and payload gets 200 OK replay of their existing order.
        ResponseEntity<OrderResponse> aliceReplay = placeOrder(product.id(), 2, sharedKey, alice.accessToken());
        assertThat(aliceReplay.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(aliceReplay.getBody().id()).isEqualTo(aliceFirst.getBody().id());

        // Same user retrying with same key and different payload gets 422 conflict.
        HttpHeaders conflictHeaders = bearerHeaders(alice.accessToken());
        conflictHeaders.set("Idempotency-Key", sharedKey);
        ResponseEntity<ApiError> aliceConflict = restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(new PlaceOrderRequest(
                        List.of(new PlaceOrderRequest.OrderItemRequest(product.id(), 4))
                ), conflictHeaders),
                ApiError.class
        );
        assertThat(aliceConflict.getStatusCode()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
        assertThat(aliceConflict.getBody().code()).isEqualTo("IDEMPOTENCY_KEY_CONFLICT");

        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM orders", Integer.class)).isEqualTo(2);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT available_quantity FROM inventory WHERE product_id = ?",
                Integer.class,
                product.id()
        )).isEqualTo(5);
    }

    @Test
    void registrationCannotCreateAdminAndValidatesPasswordAndEmailConstraints() {
        // Attempting to pass role=ADMIN in registration body still creates CUSTOMER.
        Map<String, Object> adminEscalationAttempt = Map.of(
                "email", "WannaBeAdmin@Dibskart.Test",
                "password", "StrongPass123!",
                "role", "ADMIN"
        );
        ResponseEntity<UserResponse> registerRes = restTemplate.postForEntity(
                baseUrl() + "/api/v1/auth/register",
                adminEscalationAttempt,
                UserResponse.class
        );
        assertThat(registerRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(registerRes.getBody()).isNotNull();
        assertThat(registerRes.getBody().email()).isEqualTo("wannabeadmin@dibskart.test");
        assertThat(registerRes.getBody().role()).isEqualTo(UserRole.CUSTOMER);

        AuthResponse loggedIn = login("wannabeadmin@dibskart.test", "StrongPass123!");
        assertThat(loggedIn.user().role()).isEqualTo(UserRole.CUSTOMER);

        ResponseEntity<ApiError> forbiddenAdminCall = restTemplate.exchange(
                baseUrl() + "/api/v1/products",
                HttpMethod.POST,
                new HttpEntity<>(new CreateProductRequest("ESC-SKU", "Esc", "Desc", 500L, "USD"),
                        bearerHeaders(loggedIn.accessToken())),
                ApiError.class
        );
        assertThat(forbiddenAdminCall.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
        assertThat(forbiddenAdminCall.getBody().code()).isEqualTo("FORBIDDEN");

        // Duplicate email returns 409
        ResponseEntity<ApiError> duplicateEmail = restTemplate.postForEntity(
                baseUrl() + "/api/v1/auth/register",
                new RegisterRequest("wannabeadmin@dibskart.test", "AnotherPass123!"),
                ApiError.class
        );
        assertThat(duplicateEmail.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(duplicateEmail.getBody().code()).isEqualTo("EMAIL_ALREADY_EXISTS");

        // Invalid login returns 401
        ResponseEntity<ApiError> badLogin = restTemplate.postForEntity(
                baseUrl() + "/api/v1/auth/login",
                new LoginRequest("wannabeadmin@dibskart.test", "WrongPass123!"),
                ApiError.class
        );
        assertThat(badLogin.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        assertThat(badLogin.getBody().code()).isEqualTo("INVALID_CREDENTIALS");

        // Password < 8 chars rejected
        ResponseEntity<ApiError> shortPassword = restTemplate.postForEntity(
                baseUrl() + "/api/v1/auth/register",
                new RegisterRequest("short@dibskart.test", "short7"),
                ApiError.class
        );
        assertThat(shortPassword.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(shortPassword.getBody().code()).isEqualTo("VALIDATION_ERROR");

        // Password > 72 UTF-8 bytes rejected even when char count is under 72 (25 * 3-byte chars = 75 bytes)
        String seventyFiveBytePassword = "\u20AC".repeat(25);
        ResponseEntity<ApiError> over72BytesPassword = restTemplate.postForEntity(
                baseUrl() + "/api/v1/auth/register",
                new RegisterRequest("longbytes@dibskart.test", seventyFiveBytePassword),
                ApiError.class
        );
        assertThat(over72BytesPassword.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(over72BytesPassword.getBody().code()).isEqualTo("VALIDATION_ERROR");
    }

    @Test
    void bootstrapAdminFailsIfEmailAlreadyBelongsToCustomer() {
        String conflictEmail = "existing-customer@dibskart.test";
        registerAndLoginCustomer(conflictEmail, "StrongPass123!");

        assertThatThrownBy(() -> adminBootstrapService.ensureBootstrapAdmin(conflictEmail, "AdminPass123!"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(conflictEmail)
                .hasMessageContaining("CUSTOMER");

        String role = jdbcTemplate.queryForObject(
                "SELECT role FROM users WHERE email = ?",
                String.class,
                conflictEmail
        );
        assertThat(role).isEqualTo("CUSTOMER");
    }

    @Test
    void nullUserIdInsertIsRejectedByTriggerAndOwnerlessLegacyOrderCanStillBeUpdated() {
        String adminToken = loginAsAdmin();
        ProductResponse product = createProduct("P4-LEGACY-TRIGGER", 2000L, adminToken);
        addStock(product.id(), 5, adminToken);

        // 1. Direct INSERT with NULL user_id must fail due to V4 BEFORE INSERT trigger.
        UUID rejectedOrderId = UUID.randomUUID();
        assertThatThrownBy(() -> jdbcTemplate.update("""
                INSERT INTO orders (
                    id, user_id, product_id, quantity, unit_price_cents, total_price_cents,
                    currency, status, idempotency_key, request_hash, created_at, updated_at, payment_deadline_at
                ) VALUES (?, NULL, ?, 1, 2000, 2000, 'USD', 'PENDING_PAYMENT', 'null-user-key', 'hash', NOW(), NOW(), NOW() + INTERVAL '60 seconds')
                """, rejectedOrderId, product.id()))
                .isInstanceOf(DataAccessException.class);

        // 2. Existing ownerless rows (simulated pre-Phase-4 row with user_id = NULL) remain updatable.
        AuthResponse customer = registerAndLoginCustomer("legacy-test@dibskart.test", "StrongPass123!");
        OrderResponse placed = placeOrder(product.id(), 1, "legacy-sim-key", customer.accessToken()).getBody();
        assertThat(placed).isNotNull();

        jdbcTemplate.update("UPDATE orders SET user_id = NULL WHERE id = ?", placed.id());

        int updatedRows = jdbcTemplate.update(
                "UPDATE orders SET status = 'CONFIRMED', updated_at = NOW() WHERE id = ? AND status = 'PENDING_PAYMENT'",
                placed.id()
        );
        assertThat(updatedRows).isEqualTo(1);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT status FROM orders WHERE id = ?",
                String.class,
                placed.id()
        )).isEqualTo(OrderStatus.CONFIRMED.name());

        // Customer still cannot read an ownerless order via the API (gets 404).
        ResponseEntity<ApiError> getOwnerless = restTemplate.exchange(
                baseUrl() + "/api/v1/orders/" + placed.id(),
                HttpMethod.GET,
                new HttpEntity<>(bearerHeaders(customer.accessToken())),
                ApiError.class
        );
        assertThat(getOwnerless.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(getOwnerless.getBody().code()).isEqualTo("ORDER_NOT_FOUND");
    }

    private void assertUnauthorizedApiError(ResponseEntity<ApiError> response, String expectedPath) {
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().status()).isEqualTo(401);
        assertThat(response.getBody().code()).isEqualTo("UNAUTHORIZED");
        assertThat(response.getBody().path()).isEqualTo(expectedPath);
    }

    private String encodeJwt(String secret, JwtClaimsSet claims) {
        SecretKeySpec key = new SecretKeySpec(secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256");
        JwtEncoder encoder = new NimbusJwtEncoder(new ImmutableSecret<>(key));
        return encoder.encode(JwtEncoderParameters.from(JwsHeader.with(MacAlgorithm.HS256).build(), claims))
                .getTokenValue();
    }

    private ProductResponse createProduct(String sku, long priceCents, String adminToken) {
        ResponseEntity<ProductResponse> response = restTemplate.exchange(
                baseUrl() + "/api/v1/products",
                HttpMethod.POST,
                new HttpEntity<>(new CreateProductRequest(sku, "Product " + sku, "Item", priceCents, "USD"),
                        bearerHeaders(adminToken)),
                ProductResponse.class
        );
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return response.getBody();
    }

    private StockResponse addStock(UUID productId, int quantity, String adminToken) {
        ResponseEntity<StockResponse> response = restTemplate.exchange(
                baseUrl() + "/api/v1/inventory/" + productId + "/stock",
                HttpMethod.POST,
                new HttpEntity<>(new AddStockRequest(quantity), bearerHeaders(adminToken)),
                StockResponse.class
        );
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        return response.getBody();
    }

    private ResponseEntity<OrderResponse> placeOrder(
            UUID productId,
            int quantity,
            String idempotencyKey,
            String customerToken
    ) {
        HttpHeaders headers = bearerHeaders(customerToken);
        headers.set("Idempotency-Key", idempotencyKey);
        return restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(new PlaceOrderRequest(
                        List.of(new PlaceOrderRequest.OrderItemRequest(productId, quantity))
                ), headers),
                OrderResponse.class
        );
    }
}

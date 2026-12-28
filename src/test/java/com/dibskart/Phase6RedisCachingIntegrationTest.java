package com.dibskart;

import com.dibskart.auth.AuthResponse;
import com.dibskart.cart.CartResponse;
import com.dibskart.cart.SetCartItemRequest;
import com.dibskart.catalog.CatalogProductResponse;
import com.dibskart.catalog.ProductPageResponse;
import com.dibskart.common.error.ApiError;
import com.dibskart.inventory.AddStockRequest;
import com.dibskart.inventory.StockResponse;
import com.dibskart.order.OrderResponse;
import com.dibskart.order.OrderStatus;
import com.dibskart.order.PlaceOrderRequest;
import com.dibskart.product.CreateProductRequest;
import com.dibskart.product.ProductResponse;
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
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@TestPropertySource(properties = {
        "dibskart.cache.catalog.enabled=true",
        "dibskart.cache.catalog.ttl-seconds=60",
        "dibskart.cache.catalog.max-cached-list-page=2",
        "spring.jpa.properties.hibernate.generate_statistics=true"
})
class Phase6RedisCachingIntegrationTest extends AbstractPostgresIntegrationTest {

    private static final String LIST_VERSION_KEY = "dibskart:cache:products:list:version";
    private static final String LIST_KEY_PREFIX = "dibskart:cache:products:list:v";
    private static final String DETAIL_VERSION_PREFIX = "dibskart:cache:products:detail:version:";
    private static final String DETAIL_KEY_PREFIX = "dibskart:cache:products:detail:v";

    @Autowired
    private EntityManagerFactory entityManagerFactory;

    @Test
    void firstEvictionWithMissingVersionKeysAndPostCommitBehavior() {
        String adminToken = loginAsAdmin();

        // Missing version key in Redis must behave as 0 so the first INCR bumps 0 -> 1.
        assertThat(redisTemplate.hasKey(LIST_VERSION_KEY)).isFalse();

        // Warm empty page on missing version key (stores under v0).
        ResponseEntity<ProductPageResponse> initialEmpty = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products"),
                ProductPageResponse.class
        );
        assertThat(initialEmpty.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(initialEmpty.getBody()).isNotNull();
        assertThat(initialEmpty.getBody().items()).isEmpty();
        assertThat(redisTemplate.keys(LIST_KEY_PREFIX + "0:*")).hasSize(1);
        assertThat(redisTemplate.hasKey(LIST_VERSION_KEY)).isFalse();

        // First product creation commits -> AFTER_COMMIT increments missing list version 0 -> 1.
        ProductResponse product = createProduct("P6-CACHE-01", "Redis Cached Phone", 50000L, adminToken);
        assertThat(redisTemplate.opsForValue().get(LIST_VERSION_KEY)).isEqualTo("1");

        // Next list fetch reads version 1 from Redis and sees the newly committed product.
        ResponseEntity<ProductPageResponse> afterCreate = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products"),
                ProductPageResponse.class
        );
        assertThat(afterCreate.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(afterCreate.getBody()).isNotNull();
        assertThat(afterCreate.getBody().items()).hasSize(1);
        assertThat(afterCreate.getBody().items().get(0).id()).isEqualTo(product.id());
        assertThat(afterCreate.getBody().items().get(0).inStock()).isFalse();
        assertThat(redisTemplate.keys(LIST_KEY_PREFIX + "1:*")).hasSize(1);

        // Rolled-back duplicate SKU transaction must NOT increment the version key.
        ResponseEntity<ApiError> duplicateCreate = restTemplate.exchange(
                baseUrl() + "/api/v1/products",
                HttpMethod.POST,
                new HttpEntity<>(
                        new CreateProductRequest("P6-CACHE-01", "Duplicate", "Desc", 50000L, "USD"),
                        bearerHeaders(adminToken)
                ),
                ApiError.class
        );
        assertThat(duplicateCreate.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(redisTemplate.opsForValue().get(LIST_VERSION_KEY)).isEqualTo("1");

        // Warm detail endpoint (product creation already bumped detail version 0 -> 1).
        String detailVersionKey = DETAIL_VERSION_PREFIX + product.id();
        assertThat(redisTemplate.opsForValue().get(detailVersionKey)).isEqualTo("1");
        ResponseEntity<CatalogProductResponse> initialDetail = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products/" + product.id()),
                CatalogProductResponse.class
        );
        assertThat(initialDetail.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(initialDetail.getBody()).isNotNull();
        assertThat(initialDetail.getBody().inStock()).isFalse();
        assertThat(redisTemplate.hasKey(DETAIL_KEY_PREFIX + "1:" + product.id())).isTrue();

        // Also verify missing detail version key (e.g. cold Redis before stock update) bumps 0 -> 1 cleanly.
        assertThat(redisTemplate.delete(Set.of(detailVersionKey, DETAIL_KEY_PREFIX + "1:" + product.id())))
                .isEqualTo(2L);
        ResponseEntity<CatalogProductResponse> missingVersionDetail = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products/" + product.id()),
                CatalogProductResponse.class
        );
        assertThat(missingVersionDetail.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(redisTemplate.hasKey(DETAIL_KEY_PREFIX + "0:" + product.id())).isTrue();
        assertThat(redisTemplate.hasKey(detailVersionKey)).isFalse();

        // Admin stock update commits -> AFTER_COMMIT increments both list version (1 -> 2) and detail version (0 -> 1).
        addStock(product.id(), 5, adminToken);
        assertThat(redisTemplate.opsForValue().get(LIST_VERSION_KEY)).isEqualTo("2");
        assertThat(redisTemplate.opsForValue().get(detailVersionKey)).isEqualTo("1");

        ResponseEntity<CatalogProductResponse> refreshedDetail = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products/" + product.id()),
                CatalogProductResponse.class
        );
        assertThat(refreshedDetail.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(refreshedDetail.getBody()).isNotNull();
        assertThat(refreshedDetail.getBody().inStock()).isTrue();
        assertThat(redisTemplate.hasKey(DETAIL_KEY_PREFIX + "1:" + product.id())).isTrue();
    }

    @Test
    void cacheHitsAvoidPostgresUseNormalizedKeysAndBoundWhatIsCached() {
        String adminToken = loginAsAdmin();
        ProductResponse product = createProduct("P6-HIT-01", "Mechanical Keyboard", 12000L, adminToken);
        addStock(product.id(), 3, adminToken);

        Statistics stats = entityManagerFactory.unwrap(SessionFactory.class).getStatistics();

        // First normalized list call populates Redis from PostgreSQL.
        stats.clear();
        ResponseEntity<ProductPageResponse> missList = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products?page=0&size=20&sort=priceCents,ASC"),
                ProductPageResponse.class
        );
        assertThat(missList.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(stats.getPrepareStatementCount()).isGreaterThan(0);

        // Equivalent unnormalized parameter order/casing hits the exact same normalized Redis key with 0 SQL.
        Set<String> keysAfterMiss = redisTemplate.keys("dibskart:cache:*");
        stats.clear();
        ResponseEntity<ProductPageResponse> hitList = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products?sort=priceCents,asc&size=20&page=0"),
                ProductPageResponse.class
        );
        assertThat(hitList.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(hitList.getBody()).isEqualTo(missList.getBody());
        assertThat(stats.getPrepareStatementCount()).isZero();
        assertThat(redisTemplate.keys("dibskart:cache:*")).isEqualTo(keysAfterMiss);

        // Detail miss -> detail hit with 0 SQL.
        stats.clear();
        ResponseEntity<CatalogProductResponse> missDetail = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products/" + product.id()),
                CatalogProductResponse.class
        );
        assertThat(missDetail.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(stats.getPrepareStatementCount()).isGreaterThan(0);

        stats.clear();
        ResponseEntity<CatalogProductResponse> hitDetail = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products/" + product.id()),
                CatalogProductResponse.class
        );
        assertThat(hitDetail.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(hitDetail.getBody()).isEqualTo(missDetail.getBody());
        assertThat(stats.getPrepareStatementCount()).isZero();

        // Search queries, price filters, pages above maxCachedListPage=2, and 404 details must NOT cache in Redis.
        Set<String> cachedKeysBeforeFilteredCalls = redisTemplate.keys("dibskart:cache:*");

        assertThat(restTemplate.getForEntity(URI.create(baseUrl() + "/api/v1/products?q=Keyboard"), ProductPageResponse.class)
                .getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(restTemplate.getForEntity(URI.create(baseUrl() + "/api/v1/products?minPrice=1000"), ProductPageResponse.class)
                .getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(restTemplate.getForEntity(URI.create(baseUrl() + "/api/v1/products?maxPrice=20000"), ProductPageResponse.class)
                .getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(restTemplate.getForEntity(URI.create(baseUrl() + "/api/v1/products?page=3&size=1"), ProductPageResponse.class)
                .getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(restTemplate.getForEntity(URI.create(baseUrl() + "/api/v1/products/" + UUID.randomUUID()), ApiError.class)
                .getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);

        assertThat(redisTemplate.keys("dibskart:cache:*")).isEqualTo(cachedKeysBeforeFilteredCalls);
    }

    @Test
    void ttlExpiryRefreshesFromPostgresWhileOrdersAndCartCheckoutNeverTrustStaleCache() throws Exception {
        String adminToken = loginAsAdmin();
        AuthResponse customer = registerAndLoginCustomer("cache-order@dibskart.test", "StrongPass123!");

        ProductResponse product = createProduct("P6-TTL-01", "Limited Edition Mouse", 7500L, adminToken);
        addStock(product.id(), 1, adminToken);

        // Populate detail cache while item is in stock.
        ResponseEntity<CatalogProductResponse> cachedInStock = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products/" + product.id()),
                CatalogProductResponse.class
        );
        assertThat(cachedInStock.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(cachedInStock.getBody()).isNotNull();
        assertThat(cachedInStock.getBody().inStock()).isTrue();

        String detailVersion = redisTemplate.opsForValue().get(DETAIL_VERSION_PREFIX + product.id());
        assertThat(detailVersion).isEqualTo("2");
        String detailKey = DETAIL_KEY_PREFIX + detailVersion + ":" + product.id();
        Long detailTtl = redisTemplate.getExpire(detailKey, TimeUnit.SECONDS);
        assertThat(detailTtl).isNotNull().isPositive().isLessThanOrEqualTo(60L);

        // Populate list cache and simulate a stale write into old version v1 after bumping version.
        restTemplate.getForEntity(URI.create(baseUrl() + "/api/v1/products"), ProductPageResponse.class);
        String currentListVersion = redisTemplate.opsForValue().get(LIST_VERSION_KEY);
        assertThat(currentListVersion).isEqualTo("2");
        String staleV1Key = LIST_KEY_PREFIX + "1:p0:s20:sort:createdAt:DESC";
        redisTemplate.opsForValue().set(
                staleV1Key,
                objectMapper.writeValueAsString(new ProductPageResponse(List.of(), 0, 20, 0, 0, false, false)),
                Duration.ofSeconds(60)
        );
        ResponseEntity<ProductPageResponse> currentList = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products"),
                ProductPageResponse.class
        );
        assertThat(currentList.getBody()).isNotNull();
        assertThat(currentList.getBody().items()).hasSize(1);

        // Customer places order for the single unit; public catalog detail stays cached as inStock=true until TTL expires.
        ResponseEntity<OrderResponse> firstOrder = placeOrder(product.id(), 1, "p6-order-1", customer.accessToken());
        assertThat(firstOrder.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(firstOrder.getBody()).isNotNull();
        assertThat(firstOrder.getBody().status()).isEqualTo(OrderStatus.PENDING_PAYMENT);

        Statistics stats = entityManagerFactory.unwrap(SessionFactory.class).getStatistics();
        stats.clear();
        ResponseEntity<CatalogProductResponse> stillCached = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products/" + product.id()),
                CatalogProductResponse.class
        );
        assertThat(stillCached.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(stillCached.getBody()).isNotNull();
        assertThat(stillCached.getBody().inStock()).isTrue();
        assertThat(stats.getPrepareStatementCount()).isZero();

        // Direct order placement AND cart checkout must still read live PostgreSQL stock and reject with 409.
        ResponseEntity<ApiError> secondOrder = restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(
                        new PlaceOrderRequest(List.of(new PlaceOrderRequest.OrderItemRequest(product.id(), 1))),
                        idempotentHeaders(customer.accessToken(), "p6-order-2")
                ),
                ApiError.class
        );
        assertThat(secondOrder.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(secondOrder.getBody()).isNotNull();
        assertThat(secondOrder.getBody().code()).isEqualTo("INSUFFICIENT_STOCK");

        putCartItem(product.id(), 1, customer.accessToken());
        ResponseEntity<ApiError> cartCheckout = restTemplate.exchange(
                baseUrl() + "/api/v1/cart/checkout",
                HttpMethod.POST,
                new HttpEntity<>(idempotentHeaders(customer.accessToken(), "p6-cart-2")),
                ApiError.class
        );
        assertThat(cartCheckout.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(cartCheckout.getBody()).isNotNull();
        assertThat(cartCheckout.getBody().code()).isEqualTo("INSUFFICIENT_STOCK");

        // Deterministically expire the TTL in Redis without sleeping; next GET reloads from PostgreSQL.
        assertThat(redisTemplate.expire(detailKey, Duration.ZERO)).isTrue();
        stats.clear();
        ResponseEntity<CatalogProductResponse> reloaded = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products/" + product.id()),
                CatalogProductResponse.class
        );
        assertThat(reloaded.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(reloaded.getBody()).isNotNull();
        assertThat(reloaded.getBody().inStock()).isFalse();
        assertThat(stats.getPrepareStatementCount()).isGreaterThan(0);
    }

    private ProductResponse createProduct(String sku, String name, long priceCents, String adminToken) {
        ResponseEntity<ProductResponse> response = restTemplate.exchange(
                baseUrl() + "/api/v1/products",
                HttpMethod.POST,
                new HttpEntity<>(new CreateProductRequest(sku, name, "Desc", priceCents, "USD"), bearerHeaders(adminToken)),
                ProductResponse.class
        );
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(response.getBody()).isNotNull();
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
        assertThat(response.getBody()).isNotNull();
        return response.getBody();
    }

    private ResponseEntity<OrderResponse> placeOrder(UUID productId, int quantity, String idempotencyKey, String token) {
        return restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(
                        new PlaceOrderRequest(List.of(new PlaceOrderRequest.OrderItemRequest(productId, quantity))),
                        idempotentHeaders(token, idempotencyKey)
                ),
                OrderResponse.class
        );
    }

    private void putCartItem(UUID productId, int quantity, String token) {
        ResponseEntity<CartResponse> response = restTemplate.exchange(
                baseUrl() + "/api/v1/cart/items/" + productId,
                HttpMethod.PUT,
                new HttpEntity<>(new SetCartItemRequest(quantity), bearerHeaders(token)),
                CartResponse.class
        );
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
    }

    private HttpHeaders idempotentHeaders(String token, String idempotencyKey) {
        HttpHeaders headers = bearerHeaders(token);
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("Idempotency-Key", idempotencyKey);
        return headers;
    }
}

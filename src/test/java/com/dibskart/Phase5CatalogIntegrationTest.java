package com.dibskart;

import com.dibskart.catalog.CatalogProductResponse;
import com.dibskart.catalog.ProductPageResponse;
import com.dibskart.common.error.ApiError;
import com.dibskart.inventory.AddStockRequest;
import com.dibskart.inventory.StockResponse;
import com.dibskart.order.OrderResponse;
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
import org.springframework.http.ResponseEntity;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@TestPropertySource(properties = {
        "spring.jpa.properties.hibernate.generate_statistics=true"
})
class Phase5CatalogIntegrationTest extends AbstractPostgresIntegrationTest {

    @Autowired
    private EntityManagerFactory entityManagerFactory;

    @Test
    void catalogEndpointsArePublicWhileProductAndStockMutationApisStayAdminOnly() {
        String adminToken = loginAsAdmin();
        String customerToken = registerAndLoginCustomer("catalog-cust@dibskart.test", "StrongPass123!").accessToken();
        ProductResponse product = createProduct("P5-PUB-01", "Public Gadget", "Visible to everyone", 1999L, adminToken);
        addStock(product.id(), 5, adminToken);

        // Public GET list and detail without Authorization header
        ResponseEntity<ProductPageResponse> listRes = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products"),
                ProductPageResponse.class
        );
        assertThat(listRes.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(listRes.getBody()).isNotNull();
        assertThat(listRes.getBody().items()).hasSize(1);
        assertThat(listRes.getBody().items().get(0).id()).isEqualTo(product.id());
        assertThat(listRes.getBody().items().get(0).inStock()).isTrue();

        ResponseEntity<CatalogProductResponse> detailRes = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products/" + product.id()),
                CatalogProductResponse.class
        );
        assertThat(detailRes.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(detailRes.getBody()).isNotNull();
        assertThat(detailRes.getBody().id()).isEqualTo(product.id());
        assertThat(detailRes.getBody().inStock()).isTrue();

        // Admin APIs still reject unauthenticated (401) and CUSTOMER (403)
        ResponseEntity<ApiError> unauthCreate = restTemplate.postForEntity(
                baseUrl() + "/api/v1/products",
                new CreateProductRequest("P5-NOAUTH", "No Auth", "Desc", 1000L, "USD"),
                ApiError.class
        );
        assertThat(unauthCreate.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);

        ResponseEntity<ApiError> custCreate = restTemplate.exchange(
                baseUrl() + "/api/v1/products",
                HttpMethod.POST,
                new HttpEntity<>(new CreateProductRequest("P5-CUST", "Cust", "Desc", 1000L, "USD"),
                        bearerHeaders(customerToken)),
                ApiError.class
        );
        assertThat(custCreate.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);

        ResponseEntity<ApiError> custStock = restTemplate.exchange(
                baseUrl() + "/api/v1/inventory/" + product.id() + "/stock",
                HttpMethod.POST,
                new HttpEntity<>(new AddStockRequest(5), bearerHeaders(customerToken)),
                ApiError.class
        );
        assertThat(custStock.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
    }

    @Test
    void paginationDefaultsMaxSizeAndDeepPagingLimitWorkWithoutOverflow() {
        String adminToken = loginAsAdmin();
        for (int i = 0; i < 25; i++) {
            createProduct("P5-PAGE-" + String.format("%02d", i), "Item " + i, "Desc", 1000L + i, adminToken);
        }

        // Default page=0, size=20
        ResponseEntity<ProductPageResponse> page0 = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products"),
                ProductPageResponse.class
        );
        assertThat(page0.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(page0.getBody()).isNotNull();
        assertThat(page0.getBody().page()).isZero();
        assertThat(page0.getBody().size()).isEqualTo(20);
        assertThat(page0.getBody().items()).hasSize(20);
        assertThat(page0.getBody().totalElements()).isEqualTo(25);
        assertThat(page0.getBody().totalPages()).isEqualTo(2);
        assertThat(page0.getBody().hasNext()).isTrue();
        assertThat(page0.getBody().hasPrevious()).isFalse();

        ResponseEntity<ProductPageResponse> page1 = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products?page=1"),
                ProductPageResponse.class
        );
        assertThat(page1.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(page1.getBody().items()).hasSize(5);
        assertThat(page1.getBody().hasNext()).isFalse();
        assertThat(page1.getBody().hasPrevious()).isTrue();

        // Max allowed size=100
        ResponseEntity<ProductPageResponse> maxSizePage = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products?size=100"),
                ProductPageResponse.class
        );
        assertThat(maxSizePage.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(maxSizePage.getBody().items()).hasSize(25);

        // At max depth (500 * 20 = 10,000) succeeds
        ResponseEntity<ProductPageResponse> atMaxDepth = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products?page=500&size=20"),
                ProductPageResponse.class
        );
        assertThat(atMaxDepth.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(atMaxDepth.getBody().items()).isEmpty();
    }

    @Test
    void sortingUsesAllowedFieldsWithIdAsTieBreaker() {
        String adminToken = loginAsAdmin();
        ProductResponse low = createProduct("SORT-LOW", "Zebra", "Low", 1000L, adminToken);
        ProductResponse tie1 = createProduct("SORT-TIE-1", "Beta", "Tie", 2500L, adminToken);
        ProductResponse tie2 = createProduct("SORT-TIE-2", "Alpha", "Tie", 2500L, adminToken);
        ProductResponse tie3 = createProduct("SORT-TIE-3", "Gamma", "Tie", 2500L, adminToken);
        ProductResponse high = createProduct("SORT-HIGH", "Delta", "High", 5000L, adminToken);

        List<UUID> expectedTiedOrder = List.of(tie1.id(), tie2.id(), tie3.id()).stream()
                .sorted(Comparator.comparing(UUID::toString))
                .toList();

        ResponseEntity<ProductPageResponse> ascRes = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products?sort=priceCents,asc"),
                ProductPageResponse.class
        );
        assertThat(ascRes.getStatusCode()).isEqualTo(HttpStatus.OK);
        List<UUID> ascIds = ascRes.getBody().items().stream().map(CatalogProductResponse::id).toList();
        assertThat(ascIds).containsExactly(
                low.id(),
                expectedTiedOrder.get(0),
                expectedTiedOrder.get(1),
                expectedTiedOrder.get(2),
                high.id()
        );

        ResponseEntity<ProductPageResponse> descRes = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products?sort=priceCents,desc"),
                ProductPageResponse.class
        );
        assertThat(descRes.getStatusCode()).isEqualTo(HttpStatus.OK);
        List<UUID> descIds = descRes.getBody().items().stream().map(CatalogProductResponse::id).toList();
        assertThat(descIds).containsExactly(
                high.id(),
                expectedTiedOrder.get(0),
                expectedTiedOrder.get(1),
                expectedTiedOrder.get(2),
                low.id()
        );

        ResponseEntity<ProductPageResponse> nameAsc = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products?sort=name,asc"),
                ProductPageResponse.class
        );
        assertThat(nameAsc.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(nameAsc.getBody().items())
                .extracting(CatalogProductResponse::name)
                .containsExactly("Alpha", "Beta", "Delta", "Gamma", "Zebra");
    }

    @Test
    void nameAndPriceFiltersMatchCaseInsensitivelyAndTreatWildcardsLiterally() {
        String adminToken = loginAsAdmin();
        ProductResponse pct = createProduct("FLT-PCT", "50% Cotton Tee", "Shirt", 1500L, adminToken);
        ProductResponse underscore = createProduct("FLT-UND", "Pro_Max Phone", "Phone", 4500L, adminToken);
        ProductResponse numeric500 = createProduct("FLT-500", "500 Phone", "Phone", 2500L, adminToken);
        ProductResponse gadget = createProduct("FLT-GAD", "Normal Gadget", "Other", 3500L, adminToken);
        ProductResponse upper = createProduct("FLT-CASE", "TURKISH IPHONE", "Phone", 5500L, adminToken);

        // Literal % must match "50% Cotton Tee" and NOT "500 Phone"
        ResponseEntity<ProductPageResponse> pctSearch = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products?q=" + encode("50%")),
                ProductPageResponse.class
        );
        assertThat(pctSearch.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(pctSearch.getBody().items())
                .extracting(CatalogProductResponse::id)
                .containsExactly(pct.id());

        // Literal _ must match "Pro_Max Phone" and NOT anything else
        ResponseEntity<ProductPageResponse> underscoreSearch = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products?q=" + encode("_")),
                ProductPageResponse.class
        );
        assertThat(underscoreSearch.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(underscoreSearch.getBody().items())
                .extracting(CatalogProductResponse::id)
                .containsExactly(underscore.id());

        // Case-insensitive search using Locale.ROOT
        ResponseEntity<ProductPageResponse> caseSearch = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products?q=" + encode("iPhOnE")),
                ProductPageResponse.class
        );
        assertThat(caseSearch.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(caseSearch.getBody().items())
                .extracting(CatalogProductResponse::id)
                .containsExactly(upper.id());

        // Min and max price bounds (inclusive)
        ResponseEntity<ProductPageResponse> priceRange = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products?minPrice=2500&maxPrice=4500&sort=priceCents,asc"),
                ProductPageResponse.class
        );
        assertThat(priceRange.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(priceRange.getBody().items())
                .extracting(CatalogProductResponse::id)
                .containsExactly(numeric500.id(), gadget.id(), underscore.id());

        // Combined name + price filter
        ResponseEntity<ProductPageResponse> combined = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products?q=Phone&minPrice=3000&maxPrice=5000"),
                ProductPageResponse.class
        );
        assertThat(combined.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(combined.getBody().items())
                .extracting(CatalogProductResponse::id)
                .containsExactly(underscore.id());
    }

    @Test
    void invalidQueryParametersReturn400ApiErrorAndUnknownProductReturns404() {
        List<String> badQueries = List.of(
                "?page=-1",
                "?size=0",
                "?size=101",
                "?page=501&size=20",
                "?page=2147483647",
                "?page=2147483647&size=100",
                "?minPrice=-1",
                "?maxPrice=-1",
                "?minPrice=5000&maxPrice=1000",
                "?sort=description,asc",
                "?sort=availableQuantity,desc",
                "?sort=priceCents,sideways",
                "?sort=priceCents,asc,extra",
                "?q=" + encode("phone\u0000"),
                "?q=" + encode("phone\n"),
                "?q=" + encode("x".repeat(256)),
                "?page=abc",
                "?minPrice=notanumber"
        );

        for (String query : badQueries) {
            ResponseEntity<ApiError> res = restTemplate.getForEntity(
                    URI.create(baseUrl() + "/api/v1/products" + query),
                    ApiError.class
            );
            assertThat(res.getStatusCode())
                    .withFailMessage("Expected 400 for query %s, got %s", query, res.getStatusCode())
                    .isEqualTo(HttpStatus.BAD_REQUEST);
            assertThat(res.getBody()).isNotNull();
            assertThat(res.getBody().status()).isEqualTo(400);
            assertThat(res.getBody().code()).isIn("INVALID_QUERY_PARAMETER", "INVALID_PARAMETER");
        }

        // Unknown product UUID -> 404
        ResponseEntity<ApiError> notFound = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products/" + UUID.randomUUID()),
                ApiError.class
        );
        assertThat(notFound.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(notFound.getBody()).isNotNull();
        assertThat(notFound.getBody().code()).isEqualTo("PRODUCT_NOT_FOUND");

        // Invalid UUID path -> 400
        ResponseEntity<ApiError> badUuid = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products/not-a-uuid"),
                ApiError.class
        );
        assertThat(badUuid.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(badUuid.getBody()).isNotNull();
        assertThat(badUuid.getBody().code()).isEqualTo("INVALID_PARAMETER");
    }

    @Test
    void inStockReflectsAvailabilityWithoutExposingExactQuantity() {
        String adminToken = loginAsAdmin();
        String customerToken = registerAndLoginCustomer("stock-flag@dibskart.test", "StrongPass123!").accessToken();

        ProductResponse noInventoryRow = createProduct("P5-NO-INV", "No Row", "Desc", 1000L, adminToken);
        ProductResponse stocked = createProduct("P5-STOCKED", "Stocked", "Desc", 2000L, adminToken);
        addStock(stocked.id(), 2, adminToken);

        ResponseEntity<String> rawDetail = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products/" + stocked.id()),
                String.class
        );
        assertThat(rawDetail.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(rawDetail.getBody()).contains("\"inStock\":true");
        assertThat(rawDetail.getBody()).doesNotContain("availableQuantity");

        ResponseEntity<CatalogProductResponse> missingInvRes = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products/" + noInventoryRow.id()),
                CatalogProductResponse.class
        );
        assertThat(missingInvRes.getBody().inStock()).isFalse();

        // Reserve all 2 units of stocked product -> inStock transitions to false
        HttpHeaders orderHeaders = bearerHeaders(customerToken);
        orderHeaders.set("Idempotency-Key", "deplete-stock-key");
        ResponseEntity<OrderResponse> orderRes = restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(new PlaceOrderRequest(
                        List.of(new PlaceOrderRequest.OrderItemRequest(stocked.id(), 2))
                ), orderHeaders),
                OrderResponse.class
        );
        assertThat(orderRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);

        ResponseEntity<CatalogProductResponse> depletedRes = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products/" + stocked.id()),
                CatalogProductResponse.class
        );
        assertThat(depletedRes.getBody().inStock()).isFalse();
    }

    @Test
    void queryCountDoesNotGrowWithPageSizeAcrossMixedStockStatuses() {
        String adminToken = loginAsAdmin();
        String customerToken = registerAndLoginCustomer("mix-stock@dibskart.test", "StrongPass123!").accessToken();

        // Seed 25 products:
        // - Even indices: in stock (available_quantity = 5) -> inStock = true
        // - Odd indices (i % 4 == 1): no inventory row -> inStock = false
        // - Odd indices (i % 4 == 3): inventory row depleted to 0 via order -> inStock = false
        for (int i = 0; i < 25; i++) {
            String name = String.format("CAT-%02d", i);
            ProductResponse product = createProduct("P5-MIX-" + i, name, "Desc", 1000L + i, adminToken);
            if (i % 2 == 0) {
                addStock(product.id(), 5, adminToken);
            } else if (i % 4 == 3) {
                addStock(product.id(), 1, adminToken);
                HttpHeaders headers = bearerHeaders(customerToken);
                headers.set("Idempotency-Key", "mix-deplete-" + i);
                ResponseEntity<OrderResponse> orderRes = restTemplate.exchange(
                        baseUrl() + "/api/v1/orders",
                        HttpMethod.POST,
                        new HttpEntity<>(new PlaceOrderRequest(
                                List.of(new PlaceOrderRequest.OrderItemRequest(product.id(), 1))
                        ), headers),
                        OrderResponse.class
                );
                assertThat(orderRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            }
        }

        Statistics statistics = entityManagerFactory.unwrap(SessionFactory.class).getStatistics();

        statistics.clear();
        ResponseEntity<ProductPageResponse> pageSize5 = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products?page=0&size=5&sort=name,asc"),
                ProductPageResponse.class
        );
        long queriesForSize5 = statistics.getPrepareStatementCount();

        assertThat(pageSize5.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(pageSize5.getBody()).isNotNull();
        assertThat(pageSize5.getBody().items()).hasSize(5);
        for (int i = 0; i < 5; i++) {
            CatalogProductResponse item = pageSize5.getBody().items().get(i);
            assertThat(item.name()).isEqualTo(String.format("CAT-%02d", i));
            assertThat(item.inStock()).isEqualTo(i % 2 == 0);
        }

        statistics.clear();
        ResponseEntity<ProductPageResponse> pageSize20 = restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products?page=0&size=20&sort=name,asc"),
                ProductPageResponse.class
        );
        long queriesForSize20 = statistics.getPrepareStatementCount();

        assertThat(pageSize20.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(pageSize20.getBody()).isNotNull();
        assertThat(pageSize20.getBody().items()).hasSize(20);
        for (int i = 0; i < 20; i++) {
            CatalogProductResponse item = pageSize20.getBody().items().get(i);
            assertThat(item.name()).isEqualTo(String.format("CAT-%02d", i));
            assertThat(item.inStock()).isEqualTo(i % 2 == 0);
        }

        assertThat(queriesForSize5).isBetween(1L, 3L);
        assertThat(queriesForSize20).isEqualTo(queriesForSize5);
    }

    private String encode(String value) {
        return URLEncoder.encode(value, StandardCharsets.UTF_8);
    }

    private ProductResponse createProduct(
            String sku,
            String name,
            String description,
            long priceCents,
            String adminToken
    ) {
        ResponseEntity<ProductResponse> response = restTemplate.exchange(
                baseUrl() + "/api/v1/products",
                HttpMethod.POST,
                new HttpEntity<>(new CreateProductRequest(sku, name, description, priceCents, "USD"),
                        bearerHeaders(adminToken)),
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
}

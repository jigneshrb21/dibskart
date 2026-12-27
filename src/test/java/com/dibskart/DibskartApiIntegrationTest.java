package com.dibskart;

import com.dibskart.common.error.ApiError;
import com.dibskart.inventory.AddStockRequest;
import com.dibskart.inventory.StockResponse;
import com.dibskart.order.OrderResponse;
import com.dibskart.order.OrderStatus;
import com.dibskart.order.PlaceOrderRequest;
import com.dibskart.product.CreateProductRequest;
import com.dibskart.product.ProductResponse;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class DibskartApiIntegrationTest extends AbstractPostgresIntegrationTest {

    @Test
    void fullOrderFlowSucceedsAndUpdatesStockAtomically() {
        String adminToken = loginAsAdmin();
        var customer = registerAndLoginCustomer("buyer-flow@dibskart.test", "StrongPass123!");

        ProductResponse product = createProduct("SKU-FLASH-01", "Flash Gadget", 4999L, "usd", adminToken);
        assertThat(product.currency()).isEqualTo("USD");

        StockResponse stock = addStock(product.id(), 10, adminToken);
        assertThat(stock.availableQuantity()).isEqualTo(10);

        ResponseEntity<OrderResponse> orderRes = placeOrder(product.id(), 3, "order-key-1", customer.accessToken());
        assertThat(orderRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        OrderResponse created = orderRes.getBody();
        assertThat(created).isNotNull();
        assertThat(created.userId()).isEqualTo(customer.user().id());
        assertThat(created.items()).hasSize(1);
        assertThat(created.items().get(0).productId()).isEqualTo(product.id());
        assertThat(created.items().get(0).quantity()).isEqualTo(3);
        assertThat(created.items().get(0).unitPriceCents()).isEqualTo(4999L);
        assertThat(created.items().get(0).lineTotalCents()).isEqualTo(14997L);
        assertThat(created.totalQuantity()).isEqualTo(3);
        assertThat(created.totalPriceCents()).isEqualTo(14997L);
        assertThat(created.status()).isEqualTo(OrderStatus.PENDING_PAYMENT);
        assertThat(created.paymentDeadlineAt()).isNotNull();

        ResponseEntity<OrderResponse> fetched = restTemplate.exchange(
                baseUrl() + "/api/v1/orders/" + created.id(),
                HttpMethod.GET,
                new HttpEntity<>(bearerHeaders(customer.accessToken())),
                OrderResponse.class
        );
        assertThat(fetched.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(fetched.getBody()).isEqualTo(created);

        Integer remainingStock = jdbcTemplate.queryForObject(
                "SELECT available_quantity FROM inventory WHERE product_id = ?",
                Integer.class,
                product.id()
        );
        assertThat(remainingStock).isEqualTo(7);
    }

    @Test
    void missingOrBlankIdempotencyKeyReturnsConsistentBadRequest() {
        String adminToken = loginAsAdmin();
        String customerToken = registerAndLoginCustomer("buyer-val@dibskart.test", "StrongPass123!").accessToken();
        ProductResponse product = createProduct("SKU-VAL-01", "Item", 1000L, "USD", adminToken);
        PlaceOrderRequest request = singleItemRequest(product.id(), 1);

        ResponseEntity<ApiError> missingHeader = restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(request, bearerHeaders(customerToken)),
                ApiError.class
        );
        assertThat(missingHeader.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(missingHeader.getBody()).isNotNull();
        assertThat(missingHeader.getBody().code()).isEqualTo("MISSING_HEADER");

        HttpHeaders headers = bearerHeaders(customerToken);
        headers.set("Idempotency-Key", "   ");
        ResponseEntity<ApiError> blankHeader = restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(request, headers),
                ApiError.class
        );
        assertThat(blankHeader.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(blankHeader.getBody()).isNotNull();
        assertThat(blankHeader.getBody().code()).isEqualTo("INVALID_IDEMPOTENCY_KEY");
    }

    @Test
    void quantityBoundsAndStockOverflowAreRejected() {
        String adminToken = loginAsAdmin();
        String customerToken = registerAndLoginCustomer("buyer-ovf@dibskart.test", "StrongPass123!").accessToken();
        ProductResponse product = createProduct("SKU-OVF-01", "Overflow Item", 1000L, "USD", adminToken);

        ResponseEntity<ApiError> tooManyStock = restTemplate.exchange(
                baseUrl() + "/api/v1/inventory/" + product.id() + "/stock",
                HttpMethod.POST,
                new HttpEntity<>(new AddStockRequest(1_000_001), bearerHeaders(adminToken)),
                ApiError.class
        );
        assertThat(tooManyStock.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(tooManyStock.getBody()).isNotNull();
        assertThat(tooManyStock.getBody().code()).isEqualTo("VALIDATION_ERROR");

        addStock(product.id(), 10, adminToken);
        jdbcTemplate.update(
                "UPDATE inventory SET available_quantity = ? WHERE product_id = ?",
                Integer.MAX_VALUE - 5,
                product.id()
        );

        ResponseEntity<ApiError> overflow = restTemplate.exchange(
                baseUrl() + "/api/v1/inventory/" + product.id() + "/stock",
                HttpMethod.POST,
                new HttpEntity<>(new AddStockRequest(10), bearerHeaders(adminToken)),
                ApiError.class
        );
        assertThat(overflow.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(overflow.getBody()).isNotNull();
        assertThat(overflow.getBody().code()).isEqualTo("STOCK_OVERFLOW");

        Integer stockAfterOverflowAttempt = jdbcTemplate.queryForObject(
                "SELECT available_quantity FROM inventory WHERE product_id = ?",
                Integer.class,
                product.id()
        );
        assertThat(stockAfterOverflowAttempt).isEqualTo(Integer.MAX_VALUE - 5);

        HttpHeaders headers = bearerHeaders(customerToken);
        headers.set("Idempotency-Key", "too-large-order");
        ResponseEntity<ApiError> tooManyOrder = restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(singleItemRequest(product.id(), 1_001), headers),
                ApiError.class
        );
        assertThat(tooManyOrder.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(tooManyOrder.getBody()).isNotNull();
        assertThat(tooManyOrder.getBody().code()).isEqualTo("VALIDATION_ERROR");
    }

    @Test
    void insufficientStockRollsBackOrderAndAllowsRetryAfterRestock() {
        String adminToken = loginAsAdmin();
        String customerToken = registerAndLoginCustomer("buyer-fail@dibskart.test", "StrongPass123!").accessToken();
        ProductResponse product = createProduct("SKU-FAIL-01", "Limited Item", 2000L, "USD", adminToken);
        addStock(product.id(), 1, adminToken);

        HttpHeaders headers = bearerHeaders(customerToken);
        headers.set("Idempotency-Key", "failed-then-retried-key");

        ResponseEntity<ApiError> failed = restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(singleItemRequest(product.id(), 2), headers),
                ApiError.class
        );
        assertThat(failed.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(failed.getBody()).isNotNull();
        assertThat(failed.getBody().code()).isEqualTo("INSUFFICIENT_STOCK");

        Integer orderCount = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM orders", Integer.class);
        Integer stockCount = jdbcTemplate.queryForObject(
                "SELECT available_quantity FROM inventory WHERE product_id = ?",
                Integer.class,
                product.id()
        );
        assertThat(orderCount).isZero();
        assertThat(stockCount).isEqualTo(1);

        addStock(product.id(), 1, adminToken);
        ResponseEntity<OrderResponse> retryAfterRestock =
                placeOrder(product.id(), 2, "failed-then-retried-key", customerToken);
        assertThat(retryAfterRestock.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    }

    @Test
    void reusingIdempotencyKeyWithDifferentPayloadReturnsUnprocessableEntity() {
        String adminToken = loginAsAdmin();
        String customerToken = registerAndLoginCustomer("buyer-idem@dibskart.test", "StrongPass123!").accessToken();
        ProductResponse product = createProduct("SKU-IDEM-01", "Idem Item", 1000L, "USD", adminToken);
        addStock(product.id(), 10, adminToken);

        ResponseEntity<OrderResponse> first = placeOrder(product.id(), 1, "shared-key", customerToken);
        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.CREATED);

        HttpHeaders headers = bearerHeaders(customerToken);
        headers.set("Idempotency-Key", "shared-key");
        ResponseEntity<ApiError> mismatch = restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(singleItemRequest(product.id(), 2), headers),
                ApiError.class
        );

        assertThat(mismatch.getStatusCode()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
        assertThat(mismatch.getBody()).isNotNull();
        assertThat(mismatch.getBody().code()).isEqualTo("IDEMPOTENCY_KEY_CONFLICT");
    }

    @Test
    void missingOrderReturnsNotFound() {
        String customerToken = registerAndLoginCustomer("buyer-404@dibskart.test", "StrongPass123!").accessToken();
        ResponseEntity<ApiError> response = restTemplate.exchange(
                baseUrl() + "/api/v1/orders/" + UUID.randomUUID(),
                HttpMethod.GET,
                new HttpEntity<>(bearerHeaders(customerToken)),
                ApiError.class
        );
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().code()).isEqualTo("ORDER_NOT_FOUND");
    }

    private ProductResponse createProduct(
            String sku,
            String name,
            long priceCents,
            String currency,
            String adminToken
    ) {
        ResponseEntity<ProductResponse> response = restTemplate.exchange(
                baseUrl() + "/api/v1/products",
                HttpMethod.POST,
                new HttpEntity<>(new CreateProductRequest(sku, name, "Flash sale item", priceCents, currency),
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
                new HttpEntity<>(singleItemRequest(productId, quantity), headers),
                OrderResponse.class
        );
    }

    private PlaceOrderRequest singleItemRequest(UUID productId, int quantity) {
        return new PlaceOrderRequest(List.of(new PlaceOrderRequest.OrderItemRequest(productId, quantity)));
    }
}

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

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class DibskartApiIntegrationTest extends AbstractPostgresIntegrationTest {

    @Autowired
    private TestRestTemplate restTemplate;

    @Test
    void fullOrderFlowSucceedsAndUpdatesStockAtomically() {
        ProductResponse product = createProduct("SKU-FLASH-01", "Flash Gadget", 4999L, "usd");
        assertThat(product.currency()).isEqualTo("USD");

        StockResponse stock = addStock(product.id(), 10);
        assertThat(stock.availableQuantity()).isEqualTo(10);

        ResponseEntity<OrderResponse> orderRes = placeOrder(product.id(), 3, "order-key-1");
        assertThat(orderRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        OrderResponse created = orderRes.getBody();
        assertThat(created).isNotNull();
        assertThat(created.productId()).isEqualTo(product.id());
        assertThat(created.quantity()).isEqualTo(3);
        assertThat(created.unitPriceCents()).isEqualTo(4999L);
        assertThat(created.totalPriceCents()).isEqualTo(14997L);
        assertThat(created.status()).isEqualTo(OrderStatus.PENDING_PAYMENT);
        assertThat(created.paymentDeadlineAt()).isNotNull();

        ResponseEntity<OrderResponse> fetched = restTemplate.getForEntity(
                baseUrl() + "/api/v1/orders/" + created.id(),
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
        ProductResponse product = createProduct("SKU-VAL-01", "Item", 1000L, "USD");
        PlaceOrderRequest request = new PlaceOrderRequest(product.id(), 1);

        ResponseEntity<ApiError> missingHeader = restTemplate.postForEntity(
                baseUrl() + "/api/v1/orders",
                request,
                ApiError.class
        );
        assertThat(missingHeader.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(missingHeader.getBody()).isNotNull();
        assertThat(missingHeader.getBody().code()).isEqualTo("MISSING_HEADER");

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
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
        ProductResponse product = createProduct("SKU-OVF-01", "Overflow Item", 1000L, "USD");

        ResponseEntity<ApiError> tooManyStock = restTemplate.postForEntity(
                baseUrl() + "/api/v1/inventory/" + product.id() + "/stock",
                new AddStockRequest(1_000_001),
                ApiError.class
        );
        assertThat(tooManyStock.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(tooManyStock.getBody()).isNotNull();
        assertThat(tooManyStock.getBody().code()).isEqualTo("VALIDATION_ERROR");

        addStock(product.id(), 10);
        jdbcTemplate.update(
                "UPDATE inventory SET available_quantity = ? WHERE product_id = ?",
                Integer.MAX_VALUE - 5,
                product.id()
        );

        ResponseEntity<ApiError> overflow = restTemplate.postForEntity(
                baseUrl() + "/api/v1/inventory/" + product.id() + "/stock",
                new AddStockRequest(10),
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

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("Idempotency-Key", "too-large-order");
        ResponseEntity<ApiError> tooManyOrder = restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(new PlaceOrderRequest(product.id(), 1_001), headers),
                ApiError.class
        );
        assertThat(tooManyOrder.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(tooManyOrder.getBody()).isNotNull();
        assertThat(tooManyOrder.getBody().code()).isEqualTo("VALIDATION_ERROR");
    }

    @Test
    void insufficientStockRollsBackOrderAndAllowsRetryAfterRestock() {
        ProductResponse product = createProduct("SKU-FAIL-01", "Limited Item", 2000L, "USD");
        addStock(product.id(), 1);

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("Idempotency-Key", "failed-then-retried-key");

        ResponseEntity<ApiError> failed = restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(new PlaceOrderRequest(product.id(), 2), headers),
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

        addStock(product.id(), 1);
        ResponseEntity<OrderResponse> retryAfterRestock = placeOrder(product.id(), 2, "failed-then-retried-key");
        assertThat(retryAfterRestock.getStatusCode()).isEqualTo(HttpStatus.CREATED);
    }

    @Test
    void reusingIdempotencyKeyWithDifferentPayloadReturnsUnprocessableEntity() {
        ProductResponse product = createProduct("SKU-IDEM-01", "Idem Item", 1000L, "USD");
        addStock(product.id(), 10);

        ResponseEntity<OrderResponse> first = placeOrder(product.id(), 1, "shared-key");
        assertThat(first.getStatusCode()).isEqualTo(HttpStatus.CREATED);

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("Idempotency-Key", "shared-key");
        ResponseEntity<ApiError> mismatch = restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(new PlaceOrderRequest(product.id(), 2), headers),
                ApiError.class
        );

        assertThat(mismatch.getStatusCode()).isEqualTo(HttpStatus.UNPROCESSABLE_ENTITY);
        assertThat(mismatch.getBody()).isNotNull();
        assertThat(mismatch.getBody().code()).isEqualTo("IDEMPOTENCY_KEY_CONFLICT");
    }

    @Test
    void missingOrderReturnsNotFound() {
        ResponseEntity<ApiError> response = restTemplate.getForEntity(
                baseUrl() + "/api/v1/orders/" + UUID.randomUUID(),
                ApiError.class
        );
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().code()).isEqualTo("ORDER_NOT_FOUND");
    }

    private ProductResponse createProduct(String sku, String name, long priceCents, String currency) {
        ResponseEntity<ProductResponse> response = restTemplate.postForEntity(
                baseUrl() + "/api/v1/products",
                new CreateProductRequest(sku, name, "Flash sale item", priceCents, currency),
                ProductResponse.class
        );
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(response.getBody()).isNotNull();
        return response.getBody();
    }

    private StockResponse addStock(UUID productId, int quantity) {
        ResponseEntity<StockResponse> response = restTemplate.postForEntity(
                baseUrl() + "/api/v1/inventory/" + productId + "/stock",
                new AddStockRequest(quantity),
                StockResponse.class
        );
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).isNotNull();
        return response.getBody();
    }

    private ResponseEntity<OrderResponse> placeOrder(UUID productId, int quantity, String idempotencyKey) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("Idempotency-Key", idempotencyKey);
        return restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(new PlaceOrderRequest(productId, quantity), headers),
                OrderResponse.class
        );
    }
}

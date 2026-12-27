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

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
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

class ConcurrencyFlashSaleIntegrationTest extends AbstractPostgresIntegrationTest {

    private final HttpClient httpClient = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(15))
            .build();

    @Test
    void fiveHundredConcurrentOrdersForOneHundredUnitsProduceExactResultsWithoutTimeoutsOrServerErrors()
            throws Exception {
        String adminToken = loginAsAdmin();
        String customerToken = registerAndLoginCustomer("flash-buyer@dibskart.test", "StrongPass123!").accessToken();
        ProductResponse product = createProductViaHttp("FLASH-500-100", "Flash Phone", 50_000L, "USD", adminToken);
        addStockViaHttp(product.id(), 100, adminToken);

        int totalRequests = 500;
        int workerThreads = 200;
        String payload = objectMapper.writeValueAsString(
                new PlaceOrderRequest(List.of(new PlaceOrderRequest.OrderItemRequest(product.id(), 1)))
        );

        CountDownLatch readyLatch = new CountDownLatch(workerThreads);
        CountDownLatch startLatch = new CountDownLatch(1);
        List<Future<HttpResponse<String>>> futures = new ArrayList<>(totalRequests);

        try (ExecutorService executor = Executors.newFixedThreadPool(workerThreads)) {
            for (int i = 0; i < totalRequests; i++) {
                final String idempotencyKey = "flash-order-" + i;
                final boolean signalReady = i < workerThreads;
                Callable<HttpResponse<String>> task = () -> {
                    HttpRequest request = HttpRequest.newBuilder()
                            .uri(URI.create("http://127.0.0.1:" + port + "/api/v1/orders"))
                            .timeout(Duration.ofSeconds(30))
                            .header("Content-Type", "application/json")
                            .header("Authorization", "Bearer " + customerToken)
                            .header("Idempotency-Key", idempotencyKey)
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

            List<HttpResponse<String>> responses = new ArrayList<>(totalRequests);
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
                assertThat(order.totalQuantity()).isEqualTo(1);
                assertThat(order.items()).hasSize(1);
                assertThat(order.items().get(0).quantity()).isEqualTo(1);
            }

            for (HttpResponse<String> failure : failures) {
                assertThat(failure.statusCode())
                        .withFailMessage("Expected 409 Conflict, got %s with body %s", failure.statusCode(), failure.body())
                        .isEqualTo(409);
                ApiError error = objectMapper.readValue(failure.body(), ApiError.class);
                assertThat(error.code())
                        .withFailMessage("Expected INSUFFICIENT_STOCK, got %s", error)
                        .isEqualTo("INSUFFICIENT_STOCK");
            }
        }

        Integer remainingStock = jdbcTemplate.queryForObject(
                "SELECT available_quantity FROM inventory WHERE product_id = ?",
                Integer.class,
                product.id()
        );
        Integer orderCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(DISTINCT order_id) FROM order_items WHERE product_id = ?",
                Integer.class,
                product.id()
        );
        Integer paymentRequestedOutboxCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events WHERE event_type = 'PaymentRequested'",
                Integer.class
        );
        assertThat(remainingStock).isZero();
        assertThat(orderCount).isEqualTo(100);
        assertThat(paymentRequestedOutboxCount).isEqualTo(100);
    }

    @Test
    void concurrentRequestsWithSameIdempotencyKeyCreateSingleOrder() throws Exception {
        String adminToken = loginAsAdmin();
        String customerToken = registerAndLoginCustomer("idem-buyer-1@dibskart.test", "StrongPass123!").accessToken();
        ProductResponse product = createProductViaHttp("IDEM-CONCURRENT-10", "Watch", 15_000L, "USD", adminToken);
        addStockViaHttp(product.id(), 10, adminToken);

        int concurrentCalls = 20;
        String sharedKey = "concurrent-same-key-10";
        List<HttpResponse<String>> responses =
                fireConcurrentOrdersWithSameKey(product.id(), 1, sharedKey, concurrentCalls, customerToken);

        assertThat(responses).hasSize(concurrentCalls);
        Set<UUID> orderIds = responses.stream()
                .map(r -> {
                    assertThat(r.statusCode()).isIn(200, 201);
                    return readOrder(r.body()).id();
                })
                .collect(Collectors.toSet());

        assertThat(orderIds).hasSize(1);

        Integer orderCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(DISTINCT order_id) FROM order_items WHERE product_id = ?",
                Integer.class,
                product.id()
        );
        Integer remainingStock = jdbcTemplate.queryForObject(
                "SELECT available_quantity FROM inventory WHERE product_id = ?",
                Integer.class,
                product.id()
        );
        assertThat(orderCount).isEqualTo(1);
        assertThat(remainingStock).isEqualTo(9);
    }

    @Test
    void stockIsOneAndConcurrentRequestsWithSameKeyAllGetSameOrderWithoutInsufficientStockError()
            throws Exception {
        String adminToken = loginAsAdmin();
        String customerToken = registerAndLoginCustomer("idem-buyer-2@dibskart.test", "StrongPass123!").accessToken();
        ProductResponse product = createProductViaHttp("IDEM-STOCK-ONE", "Last Unit Console", 40_000L, "USD", adminToken);
        addStockViaHttp(product.id(), 1, adminToken);

        int concurrentCalls = 25;
        String sharedKey = "concurrent-same-key-stock-one";
        List<HttpResponse<String>> responses =
                fireConcurrentOrdersWithSameKey(product.id(), 1, sharedKey, concurrentCalls, customerToken);

        assertThat(responses).hasSize(concurrentCalls);
        Set<UUID> orderIds = responses.stream()
                .map(r -> {
                    assertThat(r.statusCode())
                            .withFailMessage("Expected 200 or 201, got %s with body %s", r.statusCode(), r.body())
                            .isIn(200, 201);
                    OrderResponse order = readOrder(r.body());
                    assertThat(order.status()).isEqualTo(OrderStatus.PENDING_PAYMENT);
                    return order.id();
                })
                .collect(Collectors.toSet());

        assertThat(orderIds).hasSize(1);

        Integer orderCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(DISTINCT order_id) FROM order_items WHERE product_id = ?",
                Integer.class,
                product.id()
        );
        Integer remainingStock = jdbcTemplate.queryForObject(
                "SELECT available_quantity FROM inventory WHERE product_id = ?",
                Integer.class,
                product.id()
        );
        assertThat(orderCount).isEqualTo(1);
        assertThat(remainingStock).isZero();
    }

    private List<HttpResponse<String>> fireConcurrentOrdersWithSameKey(
            UUID productId,
            int quantity,
            String idempotencyKey,
            int concurrentCalls,
            String customerToken
    ) throws Exception {
        String payload = objectMapper.writeValueAsString(
                new PlaceOrderRequest(List.of(new PlaceOrderRequest.OrderItemRequest(productId, quantity)))
        );
        CountDownLatch readyLatch = new CountDownLatch(concurrentCalls);
        CountDownLatch startLatch = new CountDownLatch(1);
        List<Future<HttpResponse<String>>> futures = new ArrayList<>(concurrentCalls);

        try (ExecutorService executor = Executors.newFixedThreadPool(concurrentCalls)) {
            for (int i = 0; i < concurrentCalls; i++) {
                Callable<HttpResponse<String>> task = () -> {
                    HttpRequest request = HttpRequest.newBuilder()
                            .uri(URI.create("http://127.0.0.1:" + port + "/api/v1/orders"))
                            .timeout(Duration.ofSeconds(30))
                            .header("Content-Type", "application/json")
                            .header("Authorization", "Bearer " + customerToken)
                            .header("Idempotency-Key", idempotencyKey)
                            .POST(HttpRequest.BodyPublishers.ofString(payload))
                            .build();
                    readyLatch.countDown();
                    startLatch.await();
                    return httpClient.send(request, HttpResponse.BodyHandlers.ofString());
                };
                futures.add(executor.submit(task));
            }

            readyLatch.await();
            startLatch.countDown();

            List<HttpResponse<String>> responses = new ArrayList<>(concurrentCalls);
            for (Future<HttpResponse<String>> future : futures) {
                responses.add(future.get());
            }
            return responses;
        }
    }

    private ProductResponse createProductViaHttp(
            String sku,
            String name,
            long priceCents,
            String currency,
            String adminToken
    ) throws Exception {
        String body = objectMapper.writeValueAsString(
                new CreateProductRequest(sku, name, "Flash sale product", priceCents, currency)
        );
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl() + "/api/v1/products"))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .header("Authorization", "Bearer " + adminToken)
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(201);
        return objectMapper.readValue(response.body(), ProductResponse.class);
    }

    private StockResponse addStockViaHttp(UUID productId, int quantity, String adminToken) throws Exception {
        String body = objectMapper.writeValueAsString(new AddStockRequest(quantity));
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl() + "/api/v1/inventory/" + productId + "/stock"))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .header("Authorization", "Bearer " + adminToken)
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
        HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
        assertThat(response.statusCode()).isEqualTo(200);
        return objectMapper.readValue(response.body(), StockResponse.class);
    }

    private OrderResponse readOrder(String json) {
        try {
            return objectMapper.readValue(json, OrderResponse.class);
        } catch (Exception ex) {
            throw new AssertionError("Failed to parse OrderResponse from: " + json, ex);
        }
    }
}

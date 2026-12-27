package com.dibskart;

import com.dibskart.auth.AuthResponse;
import com.dibskart.flashsale.CreateFlashSaleRequest;
import com.dibskart.flashsale.FlashSaleResponse;
import com.dibskart.order.OrderResponse;
import com.dibskart.order.OrderStatus;
import com.dibskart.order.PlaceOrderRequest;
import com.dibskart.payment.PaymentGateway;
import com.dibskart.product.ProductResponse;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@TestPropertySource(properties = {
        "dibskart.payment.timeout-ms=60000",
        "dibskart.payment.expiry-poll-interval-ms=50",
        "dibskart.payment.recovery-scheduler-enabled=false"
})
class Phase5FlashSaleSagaAndPaymentFixIntegrationTest extends AbstractPhase2IntegrationTest {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Test
    void declineReleasesSaleQuantityUserAllowanceAndInventoryOnceEvenAfterSaleEnds() throws Exception {
        String adminToken = loginAsAdmin();
        AuthResponse buyer = registerAndLoginCustomer("decline-sale@dibskart.test", "StrongPass123!");
        ProductResponse product = createProductAndAddStock("P5C-DECL-SALE", 10);

        Instant now = Instant.now();
        FlashSaleResponse sale = createFlashSale(
                new CreateFlashSaleRequest(product.id(), 1_500L, now.minusSeconds(5), now.plusSeconds(120), 5, 2),
                adminToken
        );

        fakePaymentGateway.setChargeBehavior(req ->
                new PaymentGateway.ChargeResult(false, null, "FLASH_DECLINED")
        );

        ResponseEntity<OrderResponse> firstOrderRes = placeOrder(product.id(), 2, "decl-sale-1", buyer.accessToken());
        assertThat(firstOrderRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        UUID firstOrderId = firstOrderRes.getBody().id();

        awaitCondition(Duration.ofSeconds(15), "declined flash sale order releases sale, user allowance, and inventory", () -> {
            String status = jdbcTemplate.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, firstOrderId);
            Integer stock = jdbcTemplate.queryForObject("SELECT available_quantity FROM inventory WHERE product_id = ?", Integer.class, product.id());
            Integer saleRes = jdbcTemplate.queryForObject("SELECT reserved_quantity FROM flash_sales WHERE id = ?", Integer.class, sale.id());
            Integer userRes = jdbcTemplate.queryForObject(
                    "SELECT reserved_quantity FROM flash_sale_user_purchases WHERE flash_sale_id = ? AND user_id = ?",
                    Integer.class, sale.id(), buyer.user().id()
            );
            return "CANCELLED".equals(status) && stock == 10 && saleRes == 0 && userRes == 0;
        });

        // Duplicate PaymentFailed delivery must not release again or throw
        String failedPayload = jdbcTemplate.queryForObject(
                "SELECT payload FROM outbox_events WHERE aggregate_id = ? AND event_type = 'PaymentFailed'",
                String.class, firstOrderId
        );
        kafkaTemplate.send("payments.results", firstOrderId.toString(), failedPayload).get();
        awaitOrderSagaConsumerZeroLag(Duration.ofSeconds(15));

        assertThat(jdbcTemplate.queryForObject(
                "SELECT available_quantity FROM inventory WHERE product_id = ?", Integer.class, product.id()
        )).isEqualTo(10);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT reserved_quantity FROM flash_sales WHERE id = ?", Integer.class, sale.id()
        )).isZero();
        assertThat(jdbcTemplate.queryForObject(
                "SELECT reserved_quantity FROM flash_sale_user_purchases WHERE flash_sale_id = ? AND user_id = ?",
                Integer.class, sale.id(), buyer.user().id()
        )).isZero();

        // Buyer's allowance was restored, so buying 2 more units during the active sale succeeds!
        ResponseEntity<OrderResponse> secondOrderRes = placeOrder(product.id(), 2, "decl-sale-2", buyer.accessToken());
        assertThat(secondOrderRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        UUID secondOrderId = secondOrderRes.getBody().id();
        assertThat(secondOrderRes.getBody().items().get(0).unitPriceCents()).isEqualTo(1_500L);

        // Mark sale ended while the second order is being declined -> release must still restore reserved_quantity to 0
        jdbcTemplate.update(
                "UPDATE flash_sales SET ends_at = NOW() - INTERVAL '1 second' WHERE id = ?",
                sale.id()
        );

        awaitCondition(Duration.ofSeconds(15), "second declined order releases reservations even after sale ends", () -> {
            String status = jdbcTemplate.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, secondOrderId);
            Integer stock = jdbcTemplate.queryForObject("SELECT available_quantity FROM inventory WHERE product_id = ?", Integer.class, product.id());
            Integer saleRes = jdbcTemplate.queryForObject("SELECT reserved_quantity FROM flash_sales WHERE id = ?", Integer.class, sale.id());
            Integer userRes = jdbcTemplate.queryForObject(
                    "SELECT reserved_quantity FROM flash_sale_user_purchases WHERE flash_sale_id = ? AND user_id = ?",
                    Integer.class, sale.id(), buyer.user().id()
            );
            return "CANCELLED".equals(status) && stock == 10 && saleRes == 0 && userRes == 0;
        });
    }

    @Test
    void expiryRunningConcurrentlyWhileFlashSaleCheckoutsUnderLoadMaintainsExactCounts() throws Exception {
        String adminToken = loginAsAdmin();
        ProductResponse saleProduct = createProductAndAddStock("P5C-LOAD-SALE", 150);
        ProductResponse regularProduct = createProductAndAddStock("P5C-LOAD-REG", 150);

        Instant now = Instant.now();
        FlashSaleResponse sale = createFlashSale(
                new CreateFlashSaleRequest(saleProduct.id(), 1_100L, now.minusSeconds(5), now.plusSeconds(120), 80, 5),
                adminToken
        );

        int totalBuyers = 24;
        List<AuthResponse> buyers = new ArrayList<>(totalBuyers);
        for (int i = 0; i < totalBuyers; i++) {
            buyers.add(registerAndLoginCustomer("sale-load-user-" + i + "@dibskart.test", "StrongPass123!"));
        }

        // Alternate fast approvals/declines, and hold one charge with a latch until its order expires to force a refund.
        AtomicInteger seq = new AtomicInteger(0);
        AtomicReference<UUID> heldOrderId = new AtomicReference<>();
        CountDownLatch heldChargeEntered = new CountDownLatch(1);
        CountDownLatch allowHeldCharge = new CountDownLatch(1);
        fakePaymentGateway.setChargeBehavior(req -> {
            int n = seq.getAndIncrement();
            if (n == 2) {
                heldOrderId.set(req.orderId());
                heldChargeEntered.countDown();
                try {
                    allowHeldCharge.await(15, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return new PaymentGateway.ChargeResult(true, "gw-sale-late-" + req.orderId(), null);
            }
            if (n % 2 == 0) {
                return new PaymentGateway.ChargeResult(true, "gw-sale-ok-" + req.orderId(), null);
            }
            return new PaymentGateway.ChargeResult(false, null, "SALE_LOAD_DECLINE");
        });

        CountDownLatch ready = new CountDownLatch(totalBuyers);
        CountDownLatch go = new CountDownLatch(1);
        List<Future<ResponseEntity<OrderResponse>>> futures = new ArrayList<>(totalBuyers);

        try {
            try (ExecutorService executor = Executors.newFixedThreadPool(totalBuyers)) {
                for (int i = 0; i < totalBuyers; i++) {
                    final int idx = i;
                    Callable<ResponseEntity<OrderResponse>> task = () -> {
                        HttpHeaders headers = new HttpHeaders();
                        headers.setContentType(MediaType.APPLICATION_JSON);
                        headers.setBearerAuth(buyers.get(idx).accessToken());
                        headers.set("Idempotency-Key", "sale-load-order-" + idx);
                        List<PlaceOrderRequest.OrderItemRequest> items = (idx % 2 == 0)
                                ? List.of(
                                        new PlaceOrderRequest.OrderItemRequest(saleProduct.id(), 2),
                                        new PlaceOrderRequest.OrderItemRequest(regularProduct.id(), 1)
                                )
                                : List.of(
                                        new PlaceOrderRequest.OrderItemRequest(regularProduct.id(), 1),
                                        new PlaceOrderRequest.OrderItemRequest(saleProduct.id(), 2)
                                );
                        ready.countDown();
                        go.await();
                        return restTemplate.exchange(
                                baseUrl() + "/api/v1/orders",
                                HttpMethod.POST,
                                new HttpEntity<>(new PlaceOrderRequest(items), headers),
                                OrderResponse.class
                        );
                    };
                    futures.add(executor.submit(task));
                }
                ready.await(15, TimeUnit.SECONDS);
                go.countDown();

                for (Future<ResponseEntity<OrderResponse>> f : futures) {
                    ResponseEntity<OrderResponse> res = f.get(20, TimeUnit.SECONDS);
                    assertThat(res.getStatusCode()).isEqualTo(HttpStatus.CREATED);
                    assertThat(res.getBody().status()).isEqualTo(OrderStatus.PENDING_PAYMENT);
                }
            }

            assertThat(heldChargeEntered.await(15, TimeUnit.SECONDS)).isTrue();
            UUID lateOrderId = heldOrderId.get();
            assertThat(lateOrderId).isNotNull();

            // Move deadline into the past for the held order and chosen PENDING_PAYMENT orders while scheduler & saga run
            List<UUID> extraToExpire = jdbcTemplate.queryForList(
                    "SELECT id FROM orders WHERE status = 'PENDING_PAYMENT' AND id <> ? ORDER BY created_at DESC LIMIT 6",
                    UUID.class,
                    lateOrderId
            );
            jdbcTemplate.update(
                    "UPDATE orders SET payment_deadline_at = NOW() - INTERVAL '5 seconds' WHERE id = ?",
                    lateOrderId
            );
            for (UUID id : extraToExpire) {
                jdbcTemplate.update(
                        "UPDATE orders SET payment_deadline_at = NOW() - INTERVAL '5 seconds' WHERE id = ?",
                        id
                );
            }

            awaitCondition(Duration.ofSeconds(15), "held order expired by scheduler before releasing charge", () ->
                    "EXPIRED".equals(jdbcTemplate.queryForObject(
                            "SELECT status FROM orders WHERE id = ?", String.class, lateOrderId
                    ))
            );
        } finally {
            allowHeldCharge.countDown();
        }

        awaitCondition(Duration.ofSeconds(30), "all concurrent flash sale checkouts, declines, expiries, and refund settle", () -> {
            Integer pendingOrders = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM orders WHERE status = 'PENDING_PAYMENT'", Integer.class
            );
            Integer confirmedOrders = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM orders WHERE status = 'CONFIRMED'", Integer.class
            );
            Integer activityCount = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM order_activity", Integer.class
            );
            Integer unrefunded = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM payments p JOIN orders o ON o.id = p.order_id WHERE o.status = 'EXPIRED' AND p.status = 'SUCCEEDED'",
                    Integer.class
            );
            Integer refundedCount = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM payment_refunds WHERE status = 'REFUNDED'", Integer.class
            );
            return pendingOrders != null && pendingOrders == 0
                    && confirmedOrders != null && activityCount != null && confirmedOrders.equals(activityCount)
                    && unrefunded != null && unrefunded == 0
                    && refundedCount != null && refundedCount >= 1;
        });

        List<String> statuses = jdbcTemplate.queryForList("SELECT DISTINCT status FROM orders", String.class);
        assertThat(statuses).containsExactlyInAnyOrder("CONFIRMED", "CANCELLED", "EXPIRED");
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM orders WHERE status = 'CONFIRMED'", Integer.class
        )).isGreaterThanOrEqualTo(1);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM orders WHERE status = 'CANCELLED'", Integer.class
        )).isGreaterThanOrEqualTo(1);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM orders WHERE status = 'EXPIRED'", Integer.class
        )).isGreaterThanOrEqualTo(1);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM payment_refunds WHERE status = 'REFUNDED'", Integer.class
        )).isGreaterThanOrEqualTo(1);

        Integer confirmedSaleUnits = jdbcTemplate.queryForObject("""
                SELECT COALESCE(SUM(oi.quantity), 0)
                FROM order_items oi JOIN orders o ON o.id = oi.order_id
                WHERE o.status = 'CONFIRMED' AND oi.product_id = ?
                """, Integer.class, saleProduct.id());
        Integer confirmedRegularUnits = jdbcTemplate.queryForObject("""
                SELECT COALESCE(SUM(oi.quantity), 0)
                FROM order_items oi JOIN orders o ON o.id = oi.order_id
                WHERE o.status = 'CONFIRMED' AND oi.product_id = ?
                """, Integer.class, regularProduct.id());

        Integer saleReserved = jdbcTemplate.queryForObject(
                "SELECT reserved_quantity FROM flash_sales WHERE id = ?", Integer.class, sale.id()
        );
        Integer sumUserReserved = jdbcTemplate.queryForObject(
                "SELECT COALESCE(SUM(reserved_quantity), 0) FROM flash_sale_user_purchases WHERE flash_sale_id = ?",
                Integer.class, sale.id()
        );
        Integer remainingSaleStock = jdbcTemplate.queryForObject(
                "SELECT available_quantity FROM inventory WHERE product_id = ?", Integer.class, saleProduct.id()
        );
        Integer remainingRegularStock = jdbcTemplate.queryForObject(
                "SELECT available_quantity FROM inventory WHERE product_id = ?", Integer.class, regularProduct.id()
        );

        assertThat(saleReserved).isEqualTo(confirmedSaleUnits);
        assertThat(sumUserReserved).isEqualTo(confirmedSaleUnits);
        assertThat(remainingSaleStock + confirmedSaleUnits).isEqualTo(150);
        assertThat(remainingRegularStock + confirmedRegularUnits).isEqualTo(150);
    }

    private FlashSaleResponse createFlashSale(CreateFlashSaleRequest request, String adminToken) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.setBearerAuth(adminToken);
        ResponseEntity<FlashSaleResponse> res = restTemplate.exchange(
                baseUrl() + "/api/v1/flash-sales",
                HttpMethod.POST,
                new HttpEntity<>(request, headers),
                FlashSaleResponse.class
        );
        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return res.getBody();
    }
}

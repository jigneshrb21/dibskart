package com.dibskart;

import com.dibskart.auth.AuthResponse;
import com.dibskart.cart.CartResponse;
import com.dibskart.cart.SetCartItemRequest;
import com.dibskart.common.event.OrderConfirmedEvent;
import com.dibskart.common.event.PaymentRequestedEvent;
import com.dibskart.order.OrderResponse;
import com.dibskart.order.OrderStatus;
import com.dibskart.order.PlaceOrderRequest;
import com.dibskart.payment.PaymentGateway;
import com.dibskart.product.ProductResponse;
import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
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
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@TestPropertySource(properties = {
        "dibskart.payment.timeout-ms=60000",
        "dibskart.payment.expiry-poll-interval-ms=100",
        "dibskart.payment.recovery-scheduler-enabled=false"
})
class Phase5MultiItemSagaAndLoadIntegrationTest extends AbstractPhase2IntegrationTest {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Test
    void multiItemSuccessEmitsNullUnitPriceCentsAndRecordsOrderActivityItems() throws Exception {
        ProductResponse p1 = createProductAndAddStock("P5B-SAGA-1", 10);
        ProductResponse p2 = createProductAndAddStock("P5B-SAGA-2", 10);
        AuthResponse customer = registerAndLoginCustomer("saga-multi@dibskart.test", "StrongPass123!");

        setCartItem(p1.id(), 2, customer.accessToken());
        setCartItem(p2.id(), 3, customer.accessToken());

        try (KafkaConsumer<String, String> ordersConsumer =
                     createConsumerAtEnd("p5b-orders-ver-" + UUID.randomUUID(), "orders.events")) {

            ResponseEntity<OrderResponse> checkoutRes = checkoutCart("saga-multi-key", customer.accessToken());
            assertThat(checkoutRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            UUID orderId = checkoutRes.getBody().id();

            awaitCondition(Duration.ofSeconds(15), "multi-item order confirmed and activity items saved", () -> {
                String status = jdbcTemplate.queryForObject(
                        "SELECT status FROM orders WHERE id = ?",
                        String.class,
                        orderId
                );
                Integer itemActivityCount = jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM order_activity_items WHERE order_id = ?",
                        Integer.class,
                        orderId
                );
                return "CONFIRMED".equals(status) && itemActivityCount != null && itemActivityCount == 2;
            });

            List<ConsumerRecord<String, String>> records = pollUntilMatchingCount(
                    ordersConsumer, Duration.ofSeconds(5), 1, r -> orderId.toString().equals(r.key())
            );
            assertThat(records).hasSize(1);
            JsonNode eventJson = objectMapper.readTree(records.get(0).value());
            JsonNode payloadNode = eventJson.path("payload");
            assertThat(payloadNode.path("productId").isNull()).isTrue();
            assertThat(payloadNode.path("unitPriceCents").isNull()).isTrue();
            assertThat(payloadNode.path("quantity").asInt()).isEqualTo(5);
            assertThat(payloadNode.path("items")).hasSize(2);

            Integer p1Sold = jdbcTemplate.queryForObject(
                    "SELECT SUM(quantity) FROM order_activity_items WHERE product_id = ?",
                    Integer.class,
                    p1.id()
            );
            Integer p2Sold = jdbcTemplate.queryForObject(
                    "SELECT SUM(quantity) FROM order_activity_items WHERE product_id = ?",
                    Integer.class,
                    p2.id()
            );
            assertThat(p1Sold).isEqualTo(2);
            assertThat(p2Sold).isEqualTo(3);
        }
    }

    @Test
    void legacySingleItemEventsInOutboxOrKafkaContinueWorking() throws Exception {
        ProductResponse p1 = createProductAndAddStock("P5B-LEGACY-EVT", 10);

        // Legacy 7-field OrderConfirmedEvent (items == null, unitPriceCents != null)
        UUID legacyOrderId = UUID.randomUUID();
        UUID legacyEventId = UUID.randomUUID();
        OrderConfirmedEvent legacyConfirmed = new OrderConfirmedEvent(
                legacyEventId,
                OrderConfirmedEvent.EVENT_TYPE,
                OrderConfirmedEvent.AGGREGATE_TYPE,
                legacyOrderId,
                Instant.now(),
                new OrderConfirmedEvent.Payload(legacyOrderId, p1.id(), 2, 2500L, 5000L, "USD", "CONFIRMED")
        );
        kafkaTemplate.send("orders.events", legacyOrderId.toString(), objectMapper.writeValueAsString(legacyConfirmed)).get();

        awaitCondition(Duration.ofSeconds(10), "legacy OrderConfirmedEvent recorded into order_activity and items", () -> {
            Integer count = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM order_activity_items WHERE order_id = ? AND product_id = ?",
                    Integer.class,
                    legacyOrderId,
                    p1.id()
            );
            return count != null && count == 1;
        });

        // Legacy 6-field PaymentRequestedEvent (items == null)
        AuthResponse customer = registerAndLoginCustomer("legacy-pay-req@dibskart.test", "StrongPass123!");
        UUID directOrderId = UUID.randomUUID();
        jdbcTemplate.update("""
                INSERT INTO orders (
                    id, user_id, total_quantity, total_price_cents, currency, status,
                    idempotency_key, request_hash, created_at, updated_at, payment_deadline_at
                ) VALUES (?, ?, 1, 2500, 'USD', 'PENDING_PAYMENT', 'legacy-req-key', 'hash', NOW(), NOW(), NOW() + INTERVAL '30 seconds')
                """, directOrderId, customer.user().id());
        jdbcTemplate.update("""
                INSERT INTO order_items (
                    id, order_id, product_id, quantity, unit_price_cents, line_total_cents, currency, created_at
                ) VALUES (?, ?, ?, 1, 2500, 2500, 'USD', NOW())
                """, UUID.randomUUID(), directOrderId, p1.id());

        PaymentRequestedEvent legacyPaymentReq = new PaymentRequestedEvent(
                UUID.randomUUID(),
                PaymentRequestedEvent.EVENT_TYPE,
                PaymentRequestedEvent.AGGREGATE_TYPE,
                directOrderId,
                Instant.now(),
                new PaymentRequestedEvent.Payload(directOrderId, p1.id(), 1, 2500L, "USD", Instant.now().plusSeconds(30))
        );
        kafkaTemplate.send("payments.requests", directOrderId.toString(), objectMapper.writeValueAsString(legacyPaymentReq)).get();

        awaitCondition(Duration.ofSeconds(15), "legacy PaymentRequestedEvent confirmed order", () -> {
            String status = jdbcTemplate.queryForObject(
                    "SELECT status FROM orders WHERE id = ?",
                    String.class,
                    directOrderId
            );
            return "CONFIRMED".equals(status);
        });
    }

    @Test
    void multiItemDeclineAndExpiryRestoreEveryItemOnce() throws Exception {
        ProductResponse p1 = createProductAndAddStock("P5B-COMP-1", 10);
        ProductResponse p2 = createProductAndAddStock("P5B-COMP-2", 10);
        AuthResponse customer = registerAndLoginCustomer("comp-multi@dibskart.test", "StrongPass123!");

        // Decline path restores both items
        fakePaymentGateway.setChargeBehavior(req ->
                new PaymentGateway.ChargeResult(false, null, "DECLINED_MULTI")
        );
        setCartItem(p1.id(), 3, customer.accessToken());
        setCartItem(p2.id(), 4, customer.accessToken());

        UUID declinedOrderId = checkoutCart("comp-decline-key", customer.accessToken()).getBody().id();
        awaitCondition(Duration.ofSeconds(15), "multi-item decline cancels and restores both items", () -> {
            String status = jdbcTemplate.queryForObject(
                    "SELECT status FROM orders WHERE id = ?",
                    String.class,
                    declinedOrderId
            );
            Integer s1 = jdbcTemplate.queryForObject("SELECT available_quantity FROM inventory WHERE product_id = ?", Integer.class, p1.id());
            Integer s2 = jdbcTemplate.queryForObject("SELECT available_quantity FROM inventory WHERE product_id = ?", Integer.class, p2.id());
            return "CANCELLED".equals(status) && s1 != null && s1 == 10 && s2 != null && s2 == 10;
        });

        // Timeout expiry path restores both items
        CountDownLatch allowCharge = new CountDownLatch(1);
        fakePaymentGateway.setChargeBehavior(req -> {
            try {
                allowCharge.await(15, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return new PaymentGateway.ChargeResult(false, null, "LATE_DECLINE");
        });

        try {
            setCartItem(p1.id(), 2, customer.accessToken());
            setCartItem(p2.id(), 5, customer.accessToken());
            UUID expiredOrderId = checkoutCart("comp-expire-key", customer.accessToken()).getBody().id();

            jdbcTemplate.update(
                    "UPDATE orders SET payment_deadline_at = NOW() - INTERVAL '5 seconds' WHERE id = ?",
                    expiredOrderId
            );

            awaitCondition(Duration.ofSeconds(10), "multi-item timeout expires and restores both items", () -> {
                String status = jdbcTemplate.queryForObject(
                        "SELECT status FROM orders WHERE id = ?",
                        String.class,
                        expiredOrderId
                );
                Integer s1 = jdbcTemplate.queryForObject("SELECT available_quantity FROM inventory WHERE product_id = ?", Integer.class, p1.id());
                Integer s2 = jdbcTemplate.queryForObject("SELECT available_quantity FROM inventory WHERE product_id = ?", Integer.class, p2.id());
                return "EXPIRED".equals(status) && s1 != null && s1 == 10 && s2 != null && s2 == 10;
            });
        } finally {
            allowCharge.countDown();
        }
    }

    @Test
    void oppositeOrderCartCheckoutsUnderLoadWithConcurrentDeclinesAndExpiriesMaintainExactStock() throws Exception {
        ProductResponse pA = createProductAndAddStock("P5B-LOAD-A", 200);
        ProductResponse pB = createProductAndAddStock("P5B-LOAD-B", 200);

        int totalUsers = 24;
        List<String> tokens = new ArrayList<>(totalUsers);
        for (int i = 0; i < totalUsers; i++) {
            String token = registerAndLoginCustomer("opp-load-" + i + "@dibskart.test", "StrongPass123!").accessToken();
            if (i % 2 == 0) {
                setCartItem(pA.id(), 2, token);
                setCartItem(pB.id(), 3, token);
            } else {
                setCartItem(pB.id(), 3, token);
                setCartItem(pA.id(), 2, token);
            }
            tokens.add(token);
        }

        // Alternate approvals/declines, and hold one charge with a latch until its order expires to force a refund.
        AtomicInteger callSeq = new AtomicInteger(0);
        AtomicReference<UUID> heldOrderId = new AtomicReference<>();
        CountDownLatch heldChargeEntered = new CountDownLatch(1);
        CountDownLatch allowHeldCharge = new CountDownLatch(1);
        fakePaymentGateway.setChargeBehavior(req -> {
            int n = callSeq.getAndIncrement();
            if (n == 2) {
                heldOrderId.set(req.orderId());
                heldChargeEntered.countDown();
                try {
                    allowHeldCharge.await(15, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return new PaymentGateway.ChargeResult(true, "gw-late-" + req.orderId(), null);
            }
            if (n % 2 == 0) {
                return new PaymentGateway.ChargeResult(true, "gw-ok-" + req.orderId(), null);
            }
            return new PaymentGateway.ChargeResult(false, null, "LOAD_DECLINED");
        });

        CountDownLatch ready = new CountDownLatch(totalUsers);
        CountDownLatch go = new CountDownLatch(1);
        List<Future<ResponseEntity<OrderResponse>>> futures = new ArrayList<>(totalUsers);

        try {
            try (ExecutorService executor = Executors.newFixedThreadPool(totalUsers)) {
                for (int i = 0; i < totalUsers; i++) {
                    final int idx = i;
                    Callable<ResponseEntity<OrderResponse>> task = () -> {
                        ready.countDown();
                        go.await();
                        return checkoutCart("opp-load-key-" + idx, tokens.get(idx));
                    };
                    futures.add(executor.submit(task));
                }
                ready.await(15, TimeUnit.SECONDS);
                go.countDown();

                for (Future<ResponseEntity<OrderResponse>> future : futures) {
                    ResponseEntity<OrderResponse> res = future.get(20, TimeUnit.SECONDS);
                    assertThat(res.getStatusCode()).isEqualTo(HttpStatus.CREATED);
                    assertThat(res.getBody()).isNotNull();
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

        // Wait until all 24 orders settle into terminal states and all late successes finish refunding
        awaitCondition(Duration.ofSeconds(30), "all opposite-order load checkouts settle", () -> {
            Integer nonTerminal = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM orders WHERE status = 'PENDING_PAYMENT'",
                    Integer.class
            );
            Integer confirmedCount = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM orders WHERE status = 'CONFIRMED'",
                    Integer.class
            );
            Integer activityCount = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM order_activity",
                    Integer.class
            );
            Integer unrefundedLateSuccess = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM payments p JOIN orders o ON o.id = p.order_id WHERE o.status = 'EXPIRED' AND p.status = 'SUCCEEDED'",
                    Integer.class
            );
            Integer refundedCount = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM payment_refunds WHERE status = 'REFUNDED'",
                    Integer.class
            );
            return nonTerminal != null && nonTerminal == 0
                    && confirmedCount != null && activityCount != null && confirmedCount.equals(activityCount)
                    && unrefundedLateSuccess != null && unrefundedLateSuccess == 0
                    && refundedCount != null && refundedCount >= 1;
        });

        List<String> distinctStatuses = jdbcTemplate.queryForList("SELECT DISTINCT status FROM orders", String.class);
        assertThat(distinctStatuses).containsExactlyInAnyOrder("CONFIRMED", "CANCELLED", "EXPIRED");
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

        Integer confirmedQtyA = jdbcTemplate.queryForObject("""
                SELECT COALESCE(SUM(oi.quantity), 0)
                FROM order_items oi JOIN orders o ON o.id = oi.order_id
                WHERE o.status = 'CONFIRMED' AND oi.product_id = ?
                """, Integer.class, pA.id());
        Integer confirmedQtyB = jdbcTemplate.queryForObject("""
                SELECT COALESCE(SUM(oi.quantity), 0)
                FROM order_items oi JOIN orders o ON o.id = oi.order_id
                WHERE o.status = 'CONFIRMED' AND oi.product_id = ?
                """, Integer.class, pB.id());

        Integer remainingA = jdbcTemplate.queryForObject(
                "SELECT available_quantity FROM inventory WHERE product_id = ?", Integer.class, pA.id());
        Integer remainingB = jdbcTemplate.queryForObject(
                "SELECT available_quantity FROM inventory WHERE product_id = ?", Integer.class, pB.id());

        assertThat(remainingA + confirmedQtyA).isEqualTo(200);
        assertThat(remainingB + confirmedQtyB).isEqualTo(200);

        Integer soldActivityA = jdbcTemplate.queryForObject(
                "SELECT COALESCE(SUM(quantity), 0) FROM order_activity_items WHERE product_id = ?",
                Integer.class, pA.id());
        Integer soldActivityB = jdbcTemplate.queryForObject(
                "SELECT COALESCE(SUM(quantity), 0) FROM order_activity_items WHERE product_id = ?",
                Integer.class, pB.id());
        assertThat(soldActivityA).isEqualTo(confirmedQtyA);
        assertThat(soldActivityB).isEqualTo(confirmedQtyB);
    }

    private CartResponse setCartItem(UUID productId, int quantity, String token) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.setBearerAuth(token);
        ResponseEntity<CartResponse> res = restTemplate.exchange(
                baseUrl() + "/api/v1/cart/items/" + productId,
                HttpMethod.PUT,
                new HttpEntity<>(new SetCartItemRequest(quantity), headers),
                CartResponse.class
        );
        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.OK);
        return res.getBody();
    }

    private ResponseEntity<OrderResponse> checkoutCart(String key, String token) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.setBearerAuth(token);
        headers.set("Idempotency-Key", key);
        return restTemplate.exchange(
                baseUrl() + "/api/v1/cart/checkout",
                HttpMethod.POST,
                new HttpEntity<>(headers),
                OrderResponse.class
        );
    }
}

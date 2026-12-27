package com.dibskart;

import com.dibskart.auth.AuthResponse;
import com.dibskart.common.event.PaymentRequestedEvent;
import com.dibskart.flashsale.CreateFlashSaleRequest;
import com.dibskart.flashsale.FlashSaleResponse;
import com.dibskart.order.OrderResponse;
import com.dibskart.order.OrderSagaService;
import com.dibskart.order.OrderStatus;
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
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@TestPropertySource(properties = {
        "dibskart.payment.expiry-scheduler-enabled=false",
        "dibskart.payment.recovery-scheduler-enabled=false"
})
class Phase5FlashSaleBatchExpiryIntegrationTest extends AbstractPhase2IntegrationTest {

    @Autowired
    private OrderSagaService orderSagaService;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Test
    void batchExpiryReleasesOrdersFromTwoDifferentSalesOfSameProductExactlyOnce() throws Exception {
        String adminToken = loginAsAdmin();
        AuthResponse buyer1 = registerAndLoginCustomer("batch-sale-1@dibskart.test", "StrongPass123!");
        AuthResponse buyer2 = registerAndLoginCustomer("batch-sale-2@dibskart.test", "StrongPass123!");

        ProductResponse product = createProductAndAddStock("P5C-TWO-SALES", 50);

        Instant now = Instant.now();
        Instant split = now.plusSeconds(30);
        FlashSaleResponse sale1 = createFlashSale(
                new CreateFlashSaleRequest(product.id(), 1_200L, now.minusSeconds(10), split, 10, 5),
                adminToken
        );
        FlashSaleResponse sale2 = createFlashSale(
                new CreateFlashSaleRequest(product.id(), 1_400L, split, split.plusSeconds(60), 10, 5),
                adminToken
        );

        CountDownLatch order1InGateway = new CountDownLatch(1);
        CountDownLatch allowCharges = new CountDownLatch(1);
        fakePaymentGateway.setChargeBehavior(req -> {
            order1InGateway.countDown();
            try {
                allowCharges.await(15, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return new PaymentGateway.ChargeResult(false, null, "BATCH_EXPIRE_TEST_DECLINE");
        });

        UUID order1Id;
        UUID order2Id;
        try {
            // Place order 1 during sale 1 (qty=2) and wait until its PROCESSING charge enters the gateway
            ResponseEntity<OrderResponse> order1 = placeOrder(product.id(), 2, "two-sales-o1", buyer1.accessToken());
            assertThat(order1.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            order1Id = order1.getBody().id();
            assertThat(order1.getBody().items().get(0).unitPriceCents()).isEqualTo(1_200L);
            assertThat(order1InGateway.await(15, TimeUnit.SECONDS)).isTrue();

            // End sale 1 and activate sale 2 via PostgreSQL clock (non-overlapping contiguous windows)
            jdbcTemplate.update(
                    "UPDATE flash_sales SET ends_at = NOW() - INTERVAL '1 second' WHERE id = ?",
                    sale1.id()
            );
            jdbcTemplate.update(
                    "UPDATE flash_sales SET starts_at = NOW() - INTERVAL '1 second', ends_at = NOW() + INTERVAL '60 seconds' WHERE id = ?",
                    sale2.id()
            );

            // Place order 2 during sale 2 (qty=3)
            ResponseEntity<OrderResponse> order2 = placeOrder(product.id(), 3, "two-sales-o2", buyer2.accessToken());
            assertThat(order2.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            order2Id = order2.getBody().id();
            assertThat(order2.getBody().items().get(0).unitPriceCents()).isEqualTo(1_400L);

            // Backdate both orders' payment_deadline_at and expire both in ONE batch!
            jdbcTemplate.update(
                    "UPDATE orders SET payment_deadline_at = NOW() - INTERVAL '5 seconds' WHERE id IN (?, ?)",
                    order1Id, order2Id
            );

            int expiredCount = orderSagaService.expireTimedOutOrders(50);
            assertThat(expiredCount).isEqualTo(2);

            assertThat(jdbcTemplate.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, order1Id))
                    .isEqualTo("EXPIRED");
            assertThat(jdbcTemplate.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, order2Id))
                    .isEqualTo("EXPIRED");
            assertThat(jdbcTemplate.queryForObject(
                    "SELECT available_quantity FROM inventory WHERE product_id = ?", Integer.class, product.id()
            )).isEqualTo(50);
            assertThat(jdbcTemplate.queryForObject(
                    "SELECT reserved_quantity FROM flash_sales WHERE id = ?", Integer.class, sale1.id()
            )).isZero();
            assertThat(jdbcTemplate.queryForObject(
                    "SELECT reserved_quantity FROM flash_sales WHERE id = ?", Integer.class, sale2.id()
            )).isZero();
            assertThat(jdbcTemplate.queryForObject(
                    "SELECT reserved_quantity FROM flash_sale_user_purchases WHERE flash_sale_id = ? AND user_id = ?",
                    Integer.class, sale1.id(), buyer1.user().id()
            )).isZero();
            assertThat(jdbcTemplate.queryForObject(
                    "SELECT reserved_quantity FROM flash_sale_user_purchases WHERE flash_sale_id = ? AND user_id = ?",
                    Integer.class, sale2.id(), buyer2.user().id()
            )).isZero();

            // Calling batch expiry again does nothing (released at most once)
            assertThat(orderSagaService.expireTimedOutOrders(50)).isZero();
        } finally {
            allowCharges.countDown();
        }

        // order1 was already PROCESSING so its decline finishes without double-releasing;
        // order2 expired before claiming payment so the payment fix skips charging it cleanly.
        awaitCondition(Duration.ofSeconds(10), "in-flight decline finished after batch expiry", () -> {
            Integer declined = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM payments WHERE order_id = ? AND status = 'DECLINED'",
                    Integer.class, order1Id
            );
            return declined != null && declined == 1;
        });
        assertThat(fakePaymentGateway.getChargeExecutionCount(order2Id.toString())).isZero();
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM payments WHERE order_id = ?", Integer.class, order2Id
        )).isZero();
        assertThat(jdbcTemplate.queryForObject(
                "SELECT available_quantity FROM inventory WHERE product_id = ?", Integer.class, product.id()
        )).isEqualTo(50);
    }

    @Test
    void newChargeIsSkippedWhenOrderNotPendingOrPastDeadlineWithoutCallingGateway() throws Exception {
        AuthResponse buyer = registerAndLoginCustomer("skip-charge@dibskart.test", "StrongPass123!");
        ProductResponse product = createProductAndAddStock("P5C-SKIP-CHARGE", 20);

        // Insert a PENDING_PAYMENT order directly in DB whose deadline has ALREADY passed (and no payments row)
        UUID pastDeadlineOrderId = UUID.randomUUID();
        jdbcTemplate.update("""
                INSERT INTO orders (
                    id, user_id, total_quantity, total_price_cents, currency, status,
                    idempotency_key, request_hash, created_at, updated_at, payment_deadline_at
                ) VALUES (?, ?, 2, 5000, 'USD', 'PENDING_PAYMENT', 'past-deadline-direct', 'hash', NOW(), NOW(), NOW() - INTERVAL '5 seconds')
                """, pastDeadlineOrderId, buyer.user().id());
        jdbcTemplate.update("""
                INSERT INTO order_items (
                    id, order_id, product_id, quantity, unit_price_cents, line_total_cents, currency, created_at
                ) VALUES (?, ?, ?, 2, 2500, 5000, 'USD', NOW())
                """, UUID.randomUUID(), pastDeadlineOrderId, product.id());

        // Also insert an already EXPIRED order directly in DB (no payments row)
        UUID alreadyExpiredOrderId = UUID.randomUUID();
        jdbcTemplate.update("""
                INSERT INTO orders (
                    id, user_id, total_quantity, total_price_cents, currency, status,
                    idempotency_key, request_hash, created_at, updated_at, payment_deadline_at
                ) VALUES (?, ?, 1, 2500, 'USD', 'EXPIRED', 'already-expired-direct', 'hash', NOW(), NOW(), NOW() - INTERVAL '5 seconds')
                """, alreadyExpiredOrderId, buyer.user().id());
        jdbcTemplate.update("""
                INSERT INTO order_items (
                    id, order_id, product_id, quantity, unit_price_cents, line_total_cents, currency, created_at
                ) VALUES (?, ?, ?, 1, 2500, 2500, 'USD', NOW())
                """, UUID.randomUUID(), alreadyExpiredOrderId, product.id());

        // Also send a PaymentRequestedEvent for a missing orderId
        UUID missingOrderId = UUID.randomUUID();

        // Send PaymentRequested events directly to payments.requests
        for (UUID oid : new UUID[]{pastDeadlineOrderId, alreadyExpiredOrderId, missingOrderId}) {
            PaymentRequestedEvent evt = new PaymentRequestedEvent(
                    UUID.randomUUID(),
                    PaymentRequestedEvent.EVENT_TYPE,
                    PaymentRequestedEvent.AGGREGATE_TYPE,
                    oid,
                    Instant.now(),
                    new PaymentRequestedEvent.Payload(oid, product.id(), 1, 2500L, "USD", Instant.now().minusSeconds(5))
            );
            kafkaTemplate.send("payments.requests", oid.toString(), objectMapper.writeValueAsString(evt)).get();
        }

        // Wait until a control valid order's payment completes on Kafka, ensuring all prior messages on topic partitions were processed
        ResponseEntity<OrderResponse> controlOrder = placeOrder(product.id(), 1, "control-valid-charge", buyer.accessToken());
        assertThat(controlOrder.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        UUID controlId = controlOrder.getBody().id();
        awaitCondition(Duration.ofSeconds(15), "control order confirmed", () ->
                OrderStatus.CONFIRMED.name().equals(jdbcTemplate.queryForObject(
                        "SELECT status FROM orders WHERE id = ?", String.class, controlId
                ))
        );

        assertThat(fakePaymentGateway.getChargeExecutionCount(pastDeadlineOrderId.toString())).isZero();
        assertThat(fakePaymentGateway.getChargeExecutionCount(alreadyExpiredOrderId.toString())).isZero();
        assertThat(fakePaymentGateway.getChargeExecutionCount(missingOrderId.toString())).isZero();
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM payments WHERE order_id IN (?, ?, ?)",
                Integer.class, pastDeadlineOrderId, alreadyExpiredOrderId, missingOrderId
        )).isZero();
    }

    @Test
    void alreadyProcessingPaymentRetriesPastDeadlineWithSameKeyAndTriggersRefundPath() throws Exception {
        AuthResponse buyer = registerAndLoginCustomer("proc-retry@dibskart.test", "StrongPass123!");
        ProductResponse product = createProductAndAddStock("P5C-PROC-RETRY", 10);

        UUID orderId = UUID.randomUUID();
        jdbcTemplate.update("""
                INSERT INTO orders (
                    id, user_id, total_quantity, total_price_cents, currency, status,
                    idempotency_key, request_hash, created_at, updated_at, payment_deadline_at
                ) VALUES (?, ?, 2, 5000, 'USD', 'EXPIRED', 'proc-retry-expired', 'hash', NOW(), NOW(), NOW() - INTERVAL '10 seconds')
                """, orderId, buyer.user().id());
        jdbcTemplate.update("""
                INSERT INTO order_items (
                    id, order_id, product_id, quantity, unit_price_cents, line_total_cents, currency, created_at
                ) VALUES (?, ?, ?, 2, 2500, 5000, 'USD', NOW())
                """, UUID.randomUUID(), orderId, product.id());

        UUID requestEventId = UUID.randomUUID();
        // Existing PROCESSING payment (money may have been taken before crash/timeout)
        jdbcTemplate.update("""
                INSERT INTO payments (
                    id, order_id, request_event_id, amount_cents, currency, status, created_at, updated_at
                ) VALUES (?, ?, ?, 5000, 'USD', 'PROCESSING', NOW() - INTERVAL '15 seconds', NOW() - INTERVAL '15 seconds')
                """, UUID.randomUUID(), orderId, requestEventId);

        fakePaymentGateway.setChargeBehavior(req ->
                new PaymentGateway.ChargeResult(true, "gw-already-charged-" + req.orderId(), null)
        );

        PaymentRequestedEvent redelivered = new PaymentRequestedEvent(
                requestEventId,
                PaymentRequestedEvent.EVENT_TYPE,
                PaymentRequestedEvent.AGGREGATE_TYPE,
                orderId,
                Instant.now(),
                new PaymentRequestedEvent.Payload(orderId, product.id(), 2, 5000L, "USD", Instant.now().minusSeconds(10))
        );
        kafkaTemplate.send("payments.requests", orderId.toString(), objectMapper.writeValueAsString(redelivered)).get();

        awaitCondition(Duration.ofSeconds(15), "retried PROCESSING payment saves success and completes late refund", () -> {
            Integer refundedPayment = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM payments WHERE order_id = ? AND status = 'REFUNDED'",
                    Integer.class, orderId
            );
            Integer refundedRows = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM payment_refunds WHERE order_id = ? AND status = 'REFUNDED'",
                    Integer.class, orderId
            );
            return refundedPayment != null && refundedPayment == 1
                    && refundedRows != null && refundedRows == 1;
        });

        assertThat(fakePaymentGateway.getChargeExecutionCount(orderId.toString())).isEqualTo(1);
        assertThat(fakePaymentGateway.getRefundExecutionCount("refund:" + orderId)).isEqualTo(1);
        assertThat(jdbcTemplate.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, orderId))
                .isEqualTo("EXPIRED");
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

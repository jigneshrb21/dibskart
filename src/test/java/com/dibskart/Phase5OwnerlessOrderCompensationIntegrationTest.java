package com.dibskart;

import com.dibskart.auth.AuthResponse;
import com.dibskart.flashsale.CreateFlashSaleRequest;
import com.dibskart.flashsale.FlashSaleResponse;
import com.dibskart.order.OrderResponse;
import com.dibskart.order.OrderSagaService;
import com.dibskart.payment.PaymentGateway;
import com.dibskart.product.ProductResponse;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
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
class Phase5OwnerlessOrderCompensationIntegrationTest extends AbstractPhase2IntegrationTest {

    @Autowired
    private OrderSagaService orderSagaService;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Test
    void batchExpiryReleasesOldOwnerlessOrderAndNewUserOrderTogetherOnce() throws Exception {
        String adminToken = loginAsAdmin();
        AuthResponse newBuyer = registerAndLoginCustomer("old-new-batch@dibskart.test", "StrongPass123!");
        ProductResponse product = createProductAndAddStock("P5C-OLD-BATCH", 20);

        CountDownLatch firstEnteredGateway = new CountDownLatch(1);
        CountDownLatch allowChargeFinish = new CountDownLatch(1);
        fakePaymentGateway.setChargeBehavior(req -> {
            firstEnteredGateway.countDown();
            try {
                allowChargeFinish.await(15, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return new PaymentGateway.ChargeResult(false, null, "BATCH_TEST_DECLINE");
        });

        UUID oldOrderId;
        UUID newOrderId;
        FlashSaleResponse sale;
        try {
            // Create "old" non-flash-sale order normally before any flash sale exists, wait for payment claim,
            // then clear user_id to simulate a pre-Phase-4 ownerless order.
            ResponseEntity<OrderResponse> oldOrderRes = placeOrder(product.id(), 2, "old-batch-order");
            assertThat(oldOrderRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            oldOrderId = oldOrderRes.getBody().id();
            assertThat(firstEnteredGateway.await(15, TimeUnit.SECONDS)).isTrue();

            jdbcTemplate.update(
                    "UPDATE orders SET user_id = NULL, payment_deadline_at = NOW() - INTERVAL '5 seconds' WHERE id = ?",
                    oldOrderId
            );

            // Start a flash sale and create a new-style order belonging to a real user during the active sale.
            Instant now = Instant.now();
            sale = createFlashSale(
                    new CreateFlashSaleRequest(product.id(), 1_200L, now.minusSeconds(5), now.plusSeconds(60), 10, 5),
                    adminToken
            );

            ResponseEntity<OrderResponse> newOrderRes = placeOrder(
                    product.id(), 3, "new-batch-order", newBuyer.accessToken()
            );
            assertThat(newOrderRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            newOrderId = newOrderRes.getBody().id();

            jdbcTemplate.update(
                    "UPDATE orders SET payment_deadline_at = NOW() - INTERVAL '5 seconds' WHERE id = ?",
                    newOrderId
            );

            int expiredCount = orderSagaService.expireTimedOutOrders(50);
            assertThat(expiredCount).isEqualTo(2);

            assertThat(jdbcTemplate.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, oldOrderId))
                    .isEqualTo("EXPIRED");
            assertThat(jdbcTemplate.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, newOrderId))
                    .isEqualTo("EXPIRED");
            assertThat(jdbcTemplate.queryForObject(
                    "SELECT available_quantity FROM inventory WHERE product_id = ?", Integer.class, product.id()
            )).isEqualTo(20);
            assertThat(jdbcTemplate.queryForObject(
                    "SELECT reserved_quantity FROM flash_sales WHERE id = ?", Integer.class, sale.id()
            )).isZero();
            assertThat(jdbcTemplate.queryForObject(
                    "SELECT reserved_quantity FROM flash_sale_user_purchases WHERE flash_sale_id = ? AND user_id = ?",
                    Integer.class, sale.id(), newBuyer.user().id()
            )).isZero();

            assertThat(orderSagaService.expireTimedOutOrders(50)).isZero();
        } finally {
            allowChargeFinish.countDown();
        }

        awaitCondition(Duration.ofSeconds(10), "in-flight old order decline saved without extra release", () -> {
            Integer declined = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM payments WHERE order_id = ? AND status = 'DECLINED'",
                    Integer.class, oldOrderId
            );
            return declined != null && declined == 1;
        });
        assertThat(jdbcTemplate.queryForObject(
                "SELECT available_quantity FROM inventory WHERE product_id = ?", Integer.class, product.id()
        )).isEqualTo(20);
    }

    @Test
    void declineOfOldOwnerlessOrderReleasesStockOnce() throws Exception {
        ProductResponse product = createProductAndAddStock("P5C-OLD-DECLINE", 10);

        CountDownLatch enteredGateway = new CountDownLatch(1);
        CountDownLatch allowDecline = new CountDownLatch(1);
        fakePaymentGateway.setChargeBehavior(req -> {
            enteredGateway.countDown();
            try {
                allowDecline.await(15, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return new PaymentGateway.ChargeResult(false, null, "OWNERLESS_DECLINE");
        });

        UUID orderId;
        try {
            ResponseEntity<OrderResponse> orderRes = placeOrder(product.id(), 3, "old-decline-order");
            assertThat(orderRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            orderId = orderRes.getBody().id();
            assertThat(enteredGateway.await(15, TimeUnit.SECONDS)).isTrue();

            jdbcTemplate.update("UPDATE orders SET user_id = NULL WHERE id = ?", orderId);
        } finally {
            allowDecline.countDown();
        }

        awaitCondition(Duration.ofSeconds(15), "ownerless order cancelled and stock released", () -> {
            String status = jdbcTemplate.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, orderId);
            Integer stock = jdbcTemplate.queryForObject(
                    "SELECT available_quantity FROM inventory WHERE product_id = ?", Integer.class, product.id()
            );
            return "CANCELLED".equals(status) && stock != null && stock == 10;
        });

        String failedPayload = jdbcTemplate.queryForObject(
                "SELECT payload FROM outbox_events WHERE aggregate_id = ? AND event_type = 'PaymentFailed'",
                String.class, orderId
        );
        kafkaTemplate.send("payments.results", orderId.toString(), failedPayload).get();

        // Drain via @AfterAll and assert stock stayed at 10 (released exactly once)
        assertThat(jdbcTemplate.queryForObject(
                "SELECT available_quantity FROM inventory WHERE product_id = ?", Integer.class, product.id()
        )).isEqualTo(10);
    }

    @Test
    void lateSuccessOfOldOwnerlessOrderExpiresReleasesStockOnceAndRefunds() throws Exception {
        ProductResponse product = createProductAndAddStock("P5C-OLD-LATE", 10);

        CountDownLatch enteredGateway = new CountDownLatch(1);
        CountDownLatch allowSuccess = new CountDownLatch(1);
        fakePaymentGateway.setChargeBehavior(req -> {
            enteredGateway.countDown();
            try {
                allowSuccess.await(15, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return new PaymentGateway.ChargeResult(true, "gw-old-late-" + req.orderId(), null);
        });

        UUID orderId;
        try {
            ResponseEntity<OrderResponse> orderRes = placeOrder(product.id(), 4, "old-late-order");
            assertThat(orderRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            orderId = orderRes.getBody().id();
            assertThat(enteredGateway.await(15, TimeUnit.SECONDS)).isTrue();

            jdbcTemplate.update(
                    "UPDATE orders SET user_id = NULL, payment_deadline_at = NOW() - INTERVAL '5 seconds' WHERE id = ?",
                    orderId
            );
        } finally {
            allowSuccess.countDown();
        }

        awaitCondition(Duration.ofSeconds(15), "ownerless late-success order expired, stock released, and refunded", () -> {
            String status = jdbcTemplate.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, orderId);
            Integer stock = jdbcTemplate.queryForObject(
                    "SELECT available_quantity FROM inventory WHERE product_id = ?", Integer.class, product.id()
            );
            Integer refundedPayment = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM payments WHERE order_id = ? AND status = 'REFUNDED'",
                    Integer.class, orderId
            );
            Integer refundRows = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM payment_refunds WHERE order_id = ? AND status = 'REFUNDED'",
                    Integer.class, orderId
            );
            return "EXPIRED".equals(status)
                    && stock != null && stock == 10
                    && refundedPayment != null && refundedPayment == 1
                    && refundRows != null && refundRows == 1;
        });

        assertThat(fakePaymentGateway.getRefundExecutionCount("refund:" + orderId)).isEqualTo(1);
    }

    private FlashSaleResponse createFlashSale(CreateFlashSaleRequest request, String adminToken) {
        org.springframework.http.HttpHeaders headers = new org.springframework.http.HttpHeaders();
        headers.setContentType(org.springframework.http.MediaType.APPLICATION_JSON);
        headers.setBearerAuth(adminToken);
        ResponseEntity<FlashSaleResponse> res = restTemplate.exchange(
                baseUrl() + "/api/v1/flash-sales",
                org.springframework.http.HttpMethod.POST,
                new org.springframework.http.HttpEntity<>(request, headers),
                FlashSaleResponse.class
        );
        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return res.getBody();
    }
}

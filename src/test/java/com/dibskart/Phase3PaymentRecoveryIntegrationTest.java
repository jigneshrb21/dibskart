package com.dibskart;

import com.dibskart.order.OrderResponse;
import com.dibskart.order.OrderStatus;
import com.dibskart.payment.PaymentGateway;
import com.dibskart.payment.PaymentTransactionService;
import com.dibskart.product.ProductResponse;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.junit.jupiter.api.Test;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;

@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@TestPropertySource(properties = {
        "dibskart.payment.processing-recovery-age-ms=4500",
        "dibskart.payment.recovery-poll-interval-ms=100",
        "dibskart.payment.expiry-poll-interval-ms=100",
        "dibskart.payment.timeout-ms=60000"
})
class Phase3PaymentRecoveryIntegrationTest extends AbstractPhase2IntegrationTest {

    @MockitoSpyBean
    private PaymentTransactionService paymentTransactionService;

    @Test
    void staleProcessingPaymentRecoversAfterReachingDltWithSingleCharge() throws Exception {
        ProductResponse product = createProductAndAddStock("P3-RECOVER-CHARGE", 5);
        AtomicBoolean failChargeSave = new AtomicBoolean(true);
        AtomicBoolean txActiveInGateway = new AtomicBoolean(true);

        fakePaymentGateway.setChargeBehavior(req -> {
            txActiveInGateway.set(TransactionSynchronizationManager.isActualTransactionActive());
            return new PaymentGateway.ChargeResult(true, "gw-pay-rec-" + req.orderId(), null);
        });

        doAnswer(invocation -> {
            if (failChargeSave.get()) {
                throw new TransientDataAccessResourceException("Simulated persistent DB failure before DLT");
            }
            return invocation.callRealMethod();
        }).when(paymentTransactionService).recordChargeResult(any(), any());

        try (KafkaConsumer<String, String> dltConsumer =
                     createConsumerAtEnd("p3-rec-charge-dlt-" + UUID.randomUUID(), "payments.requests.DLT")) {

            ResponseEntity<OrderResponse> createdRes = placeOrder(product.id(), 2, "p3-recover-charge-key");
            assertThat(createdRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            assertThat(createdRes.getBody().status()).isEqualTo(OrderStatus.PENDING_PAYMENT);
            UUID orderId = createdRes.getBody().id();

            List<ConsumerRecord<String, String>> dltRecords = pollUntilMatchingCount(
                    dltConsumer,
                    Duration.ofSeconds(15),
                    1,
                    r -> orderId.toString().equals(r.key())
            );
            assertThat(dltRecords).hasSize(1);
            assertThat(objectMapper.readTree(dltRecords.get(0).value()).path("eventType").asText())
                    .isEqualTo("PaymentRequested");

            String statusAtDlt = jdbcTemplate.queryForObject(
                    "SELECT status FROM payments WHERE order_id = ?",
                    String.class,
                    orderId
            );
            assertThat(statusAtDlt).isEqualTo("PROCESSING");
            assertThat(fakePaymentGateway.getChargeExecutionCount(orderId.toString())).isEqualTo(1);
            assertThat(jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = ? AND event_type = 'PaymentSucceeded'",
                    Integer.class,
                    orderId
            )).isZero();

            // Allow DB saves again; recovery job must pick up stale PROCESSING payment via Postgres clock.
            failChargeSave.set(false);

            awaitCondition(Duration.ofSeconds(20), "recovery job saves charge result and confirms order", () -> {
                Integer succeededPayments = jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM payments WHERE order_id = ? AND status = 'SUCCEEDED'",
                        Integer.class,
                        orderId
                );
                String orderStatus = jdbcTemplate.queryForObject(
                        "SELECT status FROM orders WHERE id = ?",
                        String.class,
                        orderId
                );
                Integer activityCount = jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM order_activity WHERE order_id = ?",
                        Integer.class,
                        orderId
                );
                return succeededPayments != null && succeededPayments == 1
                        && "CONFIRMED".equals(orderStatus)
                        && activityCount != null && activityCount == 1;
            });

            assertThat(fakePaymentGateway.getChargeExecutionCount(orderId.toString())).isEqualTo(1);
            assertThat(txActiveInGateway.get()).isFalse();
            assertThat(jdbcTemplate.queryForObject(
                    "SELECT available_quantity FROM inventory WHERE product_id = ?",
                    Integer.class,
                    product.id()
            )).isEqualTo(3);
        }
    }

    @Test
    void staleProcessingRefundRecoversAfterReachingDltWithSingleRefund() throws Exception {
        ProductResponse product = createProductAndAddStock("P3-RECOVER-REFUND", 5);

        CountDownLatch chargeEntered = new CountDownLatch(1);
        CountDownLatch allowChargeReturn = new CountDownLatch(1);
        fakePaymentGateway.setChargeBehavior(req -> {
            chargeEntered.countDown();
            try {
                allowChargeReturn.await(15, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return new PaymentGateway.ChargeResult(true, "gw-pay-late-rec-" + req.orderId(), null);
        });

        AtomicBoolean failRefundSave = new AtomicBoolean(true);
        AtomicBoolean txActiveInRefundGateway = new AtomicBoolean(true);
        fakePaymentGateway.setRefundBehavior(req -> {
            txActiveInRefundGateway.set(TransactionSynchronizationManager.isActualTransactionActive());
            return new PaymentGateway.RefundResult("gw-ref-rec-" + req.orderId());
        });

        doAnswer(invocation -> {
            if (failRefundSave.get()) {
                throw new TransientDataAccessResourceException("Simulated persistent refund DB failure before DLT");
            }
            return invocation.callRealMethod();
        }).when(paymentTransactionService).recordRefundResult(any(), any());

        try (KafkaConsumer<String, String> dltConsumer =
                     createConsumerAtEnd("p3-rec-refund-dlt-" + UUID.randomUUID(), "payments.requests.DLT")) {

            ResponseEntity<OrderResponse> createdRes = placeOrder(product.id(), 2, "p3-recover-refund-key");
            assertThat(createdRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            UUID orderId = createdRes.getBody().id();

            assertThat(chargeEntered.await(10, TimeUnit.SECONDS)).isTrue();

            jdbcTemplate.update(
                    "UPDATE orders SET payment_deadline_at = NOW() - INTERVAL '5 seconds' WHERE id = ?",
                    orderId
            );

            awaitCondition(Duration.ofSeconds(10), "order expired before late charge completes", () -> {
                String status = jdbcTemplate.queryForObject(
                        "SELECT status FROM orders WHERE id = ?",
                        String.class,
                        orderId
                );
                Integer stock = jdbcTemplate.queryForObject(
                        "SELECT available_quantity FROM inventory WHERE product_id = ?",
                        Integer.class,
                        product.id()
                );
                return "EXPIRED".equals(status) && stock != null && stock == 5;
            });

            allowChargeReturn.countDown();

            List<ConsumerRecord<String, String>> dltRecords = pollUntilMatchingCount(
                    dltConsumer,
                    Duration.ofSeconds(15),
                    1,
                    r -> orderId.toString().equals(r.key())
            );
            assertThat(dltRecords).hasSize(1);
            assertThat(objectMapper.readTree(dltRecords.get(0).value()).path("eventType").asText())
                    .isEqualTo("PaymentRefundRequested");

            String refundStatusAtDlt = jdbcTemplate.queryForObject(
                    "SELECT status FROM payment_refunds WHERE order_id = ?",
                    String.class,
                    orderId
            );
            assertThat(refundStatusAtDlt).isEqualTo("PROCESSING");
            assertThat(fakePaymentGateway.getRefundExecutionCount("refund:" + orderId)).isEqualTo(1);

            // Allow DB saves again; recovery job must pick up stale PROCESSING refund via Postgres clock.
            failRefundSave.set(false);

            awaitCondition(Duration.ofSeconds(20), "recovery job saves refund result", () -> {
                Integer refundedRows = jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM payment_refunds WHERE order_id = ? AND status = 'REFUNDED'",
                        Integer.class,
                        orderId
                );
                Integer refundedPayments = jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM payments WHERE order_id = ? AND status = 'REFUNDED'",
                        Integer.class,
                        orderId
                );
                return refundedRows != null && refundedRows == 1
                        && refundedPayments != null && refundedPayments == 1;
            });

            assertThat(fakePaymentGateway.getRefundExecutionCount("refund:" + orderId)).isEqualTo(1);
            assertThat(txActiveInRefundGateway.get()).isFalse();
            assertThat(jdbcTemplate.queryForObject(
                    "SELECT status FROM orders WHERE id = ?",
                    String.class,
                    orderId
            )).isEqualTo("EXPIRED");
            assertThat(jdbcTemplate.queryForObject(
                    "SELECT available_quantity FROM inventory WHERE product_id = ?",
                    Integer.class,
                    product.id()
            )).isEqualTo(5);
        }
    }
}

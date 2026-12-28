package com.dibskart;

import com.dibskart.common.event.OrderConfirmedEvent;
import com.dibskart.common.event.PaymentFailedEvent;
import com.dibskart.common.event.PaymentRequestedEvent;
import com.dibskart.common.event.PaymentSucceededEvent;
import com.dibskart.order.OrderResponse;
import com.dibskart.order.OrderStatus;
import com.dibskart.payment.PaymentGateway;
import com.dibskart.payment.PaymentService;
import com.dibskart.payment.PaymentTransactionService;
import com.dibskart.product.ProductResponse;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@TestPropertySource(properties = {
        "dibskart.payment.recovery-scheduler-enabled=false"
})
class Phase3PaymentSagaIntegrationTest extends AbstractPhase2IntegrationTest {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @MockitoSpyBean
    private PaymentGateway paymentGateway;

    @MockitoSpyBean
    private PaymentService paymentService;

    @MockitoSpyBean
    private PaymentTransactionService paymentTransactionService;

    @Test
    void paymentTopicsAndDltsAreCreatedWithEqualPartitions() throws Exception {
        try (AdminClient admin = AdminClient.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()
        ))) {
            List<String> expectedTopics = List.of(
                    "orders.events", "orders.events.DLT",
                    "payments.requests", "payments.requests.DLT",
                    "payments.results", "payments.results.DLT"
            );
            Map<String, TopicDescription> descriptions = admin
                    .describeTopics(expectedTopics)
                    .allTopicNames()
                    .get();

            assertThat(descriptions).containsKeys(expectedTopics.toArray(String[]::new));
            for (String topic : expectedTopics) {
                assertThat(descriptions.get(topic).partitions()).hasSize(3);
            }
        }
    }

    @Test
    void successPathConfirmsOrderRoutesTopicsAndCallsGatewayOutsideTransaction() throws Exception {
        ProductResponse product = createProductAndAddStock("P3-SUCCESS", 10);
        AtomicBoolean txActiveDuringGatewayCall = new AtomicBoolean(true);

        fakePaymentGateway.setChargeBehavior(req -> {
            txActiveDuringGatewayCall.set(TransactionSynchronizationManager.isActualTransactionActive());
            return new PaymentGateway.ChargeResult(true, "gw-pay-success-" + req.orderId(), null);
        });

        try (KafkaConsumer<String, String> requestsConsumer =
                     createConsumerAtEnd("p3-req-ver-" + UUID.randomUUID(), "payments.requests");
             KafkaConsumer<String, String> resultsConsumer =
                     createConsumerAtEnd("p3-res-ver-" + UUID.randomUUID(), "payments.results");
             KafkaConsumer<String, String> ordersConsumer =
                     createConsumerAtEnd("p3-ord-ver-" + UUID.randomUUID(), "orders.events")) {

            ResponseEntity<OrderResponse> createdRes = placeOrder(product.id(), 3, "p3-success-key");
            assertThat(createdRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            OrderResponse created = createdRes.getBody();
            assertThat(created).isNotNull();
            assertThat(created.status()).isEqualTo(OrderStatus.PENDING_PAYMENT);
            assertThat(created.paymentDeadlineAt()).isNotNull();
            UUID orderId = created.id();

            awaitCondition(Duration.ofSeconds(15), "order confirmed and activity recorded", () -> {
                String status = jdbcTemplate.queryForObject(
                        "SELECT status FROM orders WHERE id = ?",
                        String.class,
                        orderId
                );
                Integer activity = jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM order_activity WHERE order_id = ?",
                        Integer.class,
                        orderId
                );
                return "CONFIRMED".equals(status) && activity != null && activity == 1;
            });

            assertThat(txActiveDuringGatewayCall.get()).isFalse();

            Integer remainingStock = jdbcTemplate.queryForObject(
                    "SELECT available_quantity FROM inventory WHERE product_id = ?",
                    Integer.class,
                    product.id()
            );
            assertThat(remainingStock).isEqualTo(7);

            String paymentStatus = jdbcTemplate.queryForObject(
                    "SELECT status FROM payments WHERE order_id = ?",
                    String.class,
                    orderId
            );
            assertThat(paymentStatus).isEqualTo("SUCCEEDED");

            assertThat(jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = ?",
                    Integer.class,
                    orderId
            )).isEqualTo(4);
            for (String eventType : List.of(
                    "PaymentRequested", "PaymentSucceeded", "OrderConfirmed", "OrderNotificationRequested"
            )) {
                assertThat(jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = ? AND event_type = ?",
                        Integer.class,
                        orderId,
                        eventType
                )).isEqualTo(1);
            }

            List<ConsumerRecord<String, String>> reqRecords = pollUntilMatchingCount(
                    requestsConsumer, Duration.ofSeconds(5), 1, r -> orderId.toString().equals(r.key())
            );
            List<ConsumerRecord<String, String>> resRecords = pollUntilMatchingCount(
                    resultsConsumer, Duration.ofSeconds(5), 1, r -> orderId.toString().equals(r.key())
            );
            List<ConsumerRecord<String, String>> ordRecords = pollUntilMatchingCount(
                    ordersConsumer, Duration.ofSeconds(5), 1, r -> orderId.toString().equals(r.key())
            );

            assertThat(reqRecords).hasSize(1);
            assertThat(objectMapper.readTree(reqRecords.get(0).value()).path("eventType").asText())
                    .isEqualTo(PaymentRequestedEvent.EVENT_TYPE);
            assertThat(resRecords).hasSize(1);
            assertThat(objectMapper.readTree(resRecords.get(0).value()).path("eventType").asText())
                    .isEqualTo(PaymentSucceededEvent.EVENT_TYPE);
            assertThat(ordRecords).hasSize(1);
            assertThat(objectMapper.readTree(ordRecords.get(0).value()).path("eventType").asText())
                    .isEqualTo(OrderConfirmedEvent.EVENT_TYPE);
        }
    }

    @Test
    void declinePathCancelsOrderReleasesStockAndEmitsNoOrderConfirmedEvent() throws Exception {
        ProductResponse product = createProductAndAddStock("P3-DECLINE", 10);
        fakePaymentGateway.setChargeBehavior(req ->
                new PaymentGateway.ChargeResult(false, null, "INSUFFICIENT_FUNDS")
        );

        try (KafkaConsumer<String, String> ordersConsumer =
                     createConsumerAtEnd("p3-decline-ord-" + UUID.randomUUID(), "orders.events")) {

            ResponseEntity<OrderResponse> createdRes = placeOrder(product.id(), 4, "p3-decline-key");
            assertThat(createdRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            assertThat(createdRes.getBody().status()).isEqualTo(OrderStatus.PENDING_PAYMENT);
            UUID orderId = createdRes.getBody().id();

            awaitCondition(Duration.ofSeconds(15), "order cancelled and stock released", () -> {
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
                return "CANCELLED".equals(status) && stock != null && stock == 10;
            });

            String paymentStatus = jdbcTemplate.queryForObject(
                    "SELECT status FROM payments WHERE order_id = ?",
                    String.class,
                    orderId
            );
            String failureReason = jdbcTemplate.queryForObject(
                    "SELECT failure_reason FROM payments WHERE order_id = ?",
                    String.class,
                    orderId
            );
            assertThat(paymentStatus).isEqualTo("DECLINED");
            assertThat(failureReason).isEqualTo("INSUFFICIENT_FUNDS");

            Integer orderConfirmedCount = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = ? AND event_type = 'OrderConfirmed'",
                    Integer.class,
                    orderId
            );
            Integer activityCount = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM order_activity WHERE order_id = ?",
                    Integer.class,
                    orderId
            );
            assertThat(orderConfirmedCount).isZero();
            assertThat(activityCount).isZero();

            List<ConsumerRecord<String, String>> ordRecords = pollUntilMatchingCount(
                    ordersConsumer, Duration.ofSeconds(2), 1, r -> orderId.toString().equals(r.key())
            );
            assertThat(ordRecords).isEmpty();
        }
    }

    @Test
    void duplicatePaymentEventsHaveSingleEffectAndNeverChargeTwice() throws Exception {
        ProductResponse product = createProductAndAddStock("P3-DUP-PAY", 10);
        ResponseEntity<OrderResponse> createdRes = placeOrder(product.id(), 2, "p3-dup-pay-key");
        assertThat(createdRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        UUID orderId = createdRes.getBody().id();

        awaitCondition(Duration.ofSeconds(15), "order confirmed before duplicate injection", () -> {
            String status = jdbcTemplate.queryForObject(
                    "SELECT status FROM orders WHERE id = ?",
                    String.class,
                    orderId
            );
            Integer activity = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM order_activity WHERE order_id = ?",
                    Integer.class,
                    orderId
            );
            return "CONFIRMED".equals(status) && activity != null && activity == 1;
        });

        String paymentRequestedJson = jdbcTemplate.queryForObject(
                "SELECT payload FROM outbox_events WHERE aggregate_id = ? AND event_type = 'PaymentRequested'",
                String.class,
                orderId
        );
        String paymentSucceededJson = jdbcTemplate.queryForObject(
                "SELECT payload FROM outbox_events WHERE aggregate_id = ? AND event_type = 'PaymentSucceeded'",
                String.class,
                orderId
        );

        kafkaTemplate.send("payments.requests", orderId.toString(), paymentRequestedJson).get();
        kafkaTemplate.send("payments.requests", orderId.toString(), paymentRequestedJson).get();
        kafkaTemplate.send("payments.results", orderId.toString(), paymentSucceededJson).get();

        verify(paymentService, timeout(10_000).times(3))
                .handlePaymentRequested(argThat(e -> e != null && orderId.equals(e.aggregateId())));

        assertThat(fakePaymentGateway.getChargeExecutionCount(orderId.toString())).isEqualTo(1);
        verify(paymentGateway, times(1)).charge(argThat(req -> orderId.equals(req.orderId())));

        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM payments WHERE order_id = ?",
                Integer.class,
                orderId
        )).isEqualTo(1);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = ?",
                Integer.class,
                orderId
        )).isEqualTo(4);
        for (String eventType : List.of(
                "PaymentRequested", "PaymentSucceeded", "OrderConfirmed", "OrderNotificationRequested"
        )) {
            assertThat(jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = ? AND event_type = ?",
                    Integer.class,
                    orderId,
                    eventType
            )).isEqualTo(1);
        }
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM order_activity WHERE order_id = ?",
                Integer.class,
                orderId
        )).isEqualTo(1);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT available_quantity FROM inventory WHERE product_id = ?",
                Integer.class,
                product.id()
        )).isEqualTo(8);
    }

    @Test
    void crashAfterSuccessfulChargeBeforeSavingResultRecoversOnRedeliveryWithOneCharge() throws Exception {
        ProductResponse product = createProductAndAddStock("P3-CRASH-CHARGE", 5);
        AtomicInteger saveAttempts = new AtomicInteger(0);

        doAnswer(invocation -> {
            if (saveAttempts.incrementAndGet() == 1) {
                throw new TransientDataAccessResourceException("Simulated crash after charge before DB save");
            }
            return invocation.callRealMethod();
        }).when(paymentTransactionService).recordChargeResult(any(), any());

        ResponseEntity<OrderResponse> createdRes = placeOrder(product.id(), 1, "p3-crash-charge-key");
        assertThat(createdRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        UUID orderId = createdRes.getBody().id();

        awaitCondition(Duration.ofSeconds(15), "order confirmed after redelivery recovery", () -> {
            String status = jdbcTemplate.queryForObject(
                    "SELECT status FROM orders WHERE id = ?",
                    String.class,
                    orderId
            );
            Integer payRows = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM payments WHERE order_id = ? AND status = 'SUCCEEDED'",
                    Integer.class,
                    orderId
            );
            return "CONFIRMED".equals(status) && payRows != null && payRows == 1;
        });

        // Redelivery saw PROCESSING, called gateway again with same idempotencyKey, and gateway charged only once.
        verify(paymentGateway, times(2)).charge(argThat(req -> orderId.equals(req.orderId())));
        assertThat(fakePaymentGateway.getChargeExecutionCount(orderId.toString())).isEqualTo(1);

        String savedRef = jdbcTemplate.queryForObject(
                "SELECT gateway_reference FROM payments WHERE order_id = ?",
                String.class,
                orderId
        );
        assertThat(savedRef).isNotBlank();
    }

    @Test
    void crashAfterSuccessfulRefundBeforeSavingResultRecoversOnRedeliveryWithOneRefund() throws Exception {
        ProductResponse product = createProductAndAddStock("P3-CRASH-REFUND", 5);

        // Hold charge in flight until we expire the order past its deadline, then let charge succeed.
        java.util.concurrent.CountDownLatch chargeEntered = new java.util.concurrent.CountDownLatch(1);
        java.util.concurrent.CountDownLatch allowChargeReturn = new java.util.concurrent.CountDownLatch(1);
        fakePaymentGateway.setChargeBehavior(req -> {
            chargeEntered.countDown();
            try {
                allowChargeReturn.await(15, java.util.concurrent.TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return new PaymentGateway.ChargeResult(true, "gw-pay-late-" + req.orderId(), null);
        });

        AtomicInteger refundSaveAttempts = new AtomicInteger(0);
        doAnswer(invocation -> {
            if (refundSaveAttempts.incrementAndGet() == 1) {
                throw new TransientDataAccessResourceException("Simulated crash after refund before DB save");
            }
            return invocation.callRealMethod();
        }).when(paymentTransactionService).recordRefundResult(any(), any());

        UUID orderId;
        try {
            ResponseEntity<OrderResponse> createdRes = placeOrder(product.id(), 2, "p3-crash-refund-key");
            assertThat(createdRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            orderId = createdRes.getBody().id();

            assertThat(chargeEntered.await(10, java.util.concurrent.TimeUnit.SECONDS)).isTrue();

            // Advance deadline into the past using PostgreSQL clock so OrderExpiryScheduler expires it.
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
        } finally {
            allowChargeReturn.countDown();
        }

        awaitCondition(Duration.ofSeconds(15), "refund recovered and saved after crash", () -> {
            Integer refundRows = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM payment_refunds WHERE order_id = ? AND status = 'REFUNDED'",
                    Integer.class,
                    orderId
            );
            Integer paymentRows = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM payments WHERE order_id = ? AND status = 'REFUNDED'",
                    Integer.class,
                    orderId
            );
            return refundRows != null && refundRows == 1 && paymentRows != null && paymentRows == 1;
        });

        // Redelivery saw payment_refunds PROCESSING, called refund again with same key, and refunded only once.
        verify(paymentGateway, times(2)).refund(argThat(req -> orderId.equals(req.orderId())));
        assertThat(fakePaymentGateway.getRefundExecutionCount("refund:" + orderId)).isEqualTo(1);

        String orderStatus = jdbcTemplate.queryForObject(
                "SELECT status FROM orders WHERE id = ?",
                String.class,
                orderId
        );
        Integer remainingStock = jdbcTemplate.queryForObject(
                "SELECT available_quantity FROM inventory WHERE product_id = ?",
                Integer.class,
                product.id()
        );
        assertThat(orderStatus).isEqualTo("EXPIRED");
        assertThat(remainingStock).isEqualTo(5);
    }
}

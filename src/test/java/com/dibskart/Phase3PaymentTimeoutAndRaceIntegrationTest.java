package com.dibskart;

import com.dibskart.order.OrderExpiryScheduler;
import com.dibskart.order.OrderPaymentResultsConsumer;
import com.dibskart.order.OrderResponse;
import com.dibskart.order.OrderSagaService;
import com.dibskart.order.OrderStatus;
import com.dibskart.payment.PaymentGateway;
import com.dibskart.product.ProductResponse;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;

@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@TestPropertySource(properties = {
        "dibskart.payment.timeout-ms=1200",
        "dibskart.payment.expiry-poll-interval-ms=100"
})
class Phase3PaymentTimeoutAndRaceIntegrationTest extends AbstractPhase2IntegrationTest {

    @Autowired
    private OrderSagaService orderSagaService;

    @MockitoSpyBean
    private OrderPaymentResultsConsumer orderPaymentResultsConsumer;

    @MockitoSpyBean
    private OrderExpiryScheduler orderExpiryScheduler;

    @Test
    void timeoutExpiresOrderAndReleasesStockWithoutOrderConfirmed() throws Exception {
        ProductResponse product = createProductAndAddStock("P3-TIMEOUT", 10);

        CountDownLatch allowChargeToFinish = new CountDownLatch(1);
        fakePaymentGateway.setChargeBehavior(req -> {
            try {
                allowChargeToFinish.await(15, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return new PaymentGateway.ChargeResult(false, null, "GATEWAY_TIMEOUT_DECLINED");
        });

        UUID orderId;
        try {
            ResponseEntity<OrderResponse> createdRes = placeOrder(product.id(), 3, "p3-timeout-key");
            assertThat(createdRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            assertThat(createdRes.getBody().status()).isEqualTo(OrderStatus.PENDING_PAYMENT);
            orderId = createdRes.getBody().id();

            awaitCondition(Duration.ofSeconds(10), "order expired and stock released", () -> {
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
                return "EXPIRED".equals(status) && stock != null && stock == 10;
            });
        } finally {
            allowChargeToFinish.countDown();
        }

        awaitCondition(Duration.ofSeconds(10), "late decline processed without double release", () -> {
            Integer declinedCount = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM payments WHERE order_id = ? AND status = 'DECLINED'",
                    Integer.class,
                    orderId
            );
            return declinedCount != null && declinedCount == 1;
        });

        Integer stockAfterLateDecline = jdbcTemplate.queryForObject(
                "SELECT available_quantity FROM inventory WHERE product_id = ?",
                Integer.class,
                product.id()
        );
        Integer confirmedEvents = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events WHERE event_type = 'OrderConfirmed'",
                Integer.class
        );
        assertThat(stockAfterLateDecline).isEqualTo(10);
        assertThat(confirmedEvents).isZero();
    }

    @Test
    void paymentSuccessRacingWithExpiryYieldsOneConsistentFinalStateAndStock() throws Exception {
        ProductResponse product = createProductAndAddStock("P3-RACE", 10);

        // Synchronize PaymentSucceeded consumption and OrderExpiryScheduler so they contend on the same order row.
        CyclicBarrier raceBarrier = new CyclicBarrier(2);
        AtomicBoolean consumerWaiting = new AtomicBoolean(true);
        AtomicBoolean schedulerWaiting = new AtomicBoolean(true);
        AtomicReference<Throwable> barrierFailure = new AtomicReference<>();

        doAnswer(invocation -> {
            if (consumerWaiting.compareAndSet(true, false)) {
                try {
                    raceBarrier.await(10, TimeUnit.SECONDS);
                } catch (Exception ex) {
                    barrierFailure.compareAndSet(null, ex);
                    throw new AssertionError("Payment consumer race barrier failed", ex);
                }
            }
            return invocation.callRealMethod();
        }).when(orderPaymentResultsConsumer).onMessage(any());

        doAnswer(invocation -> {
            if (schedulerWaiting.get()) {
                Integer eligible = jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM orders WHERE status = 'PENDING_PAYMENT' AND payment_deadline_at <= NOW()",
                        Integer.class
                );
                if (eligible != null && eligible > 0 && schedulerWaiting.compareAndSet(true, false)) {
                    try {
                        raceBarrier.await(10, TimeUnit.SECONDS);
                    } catch (Exception ex) {
                        barrierFailure.compareAndSet(null, ex);
                        throw new AssertionError("Expiry scheduler race barrier failed", ex);
                    }
                }
            }
            return invocation.callRealMethod();
        }).when(orderExpiryScheduler).scheduledExpireOrders();

        // Hold payment success slightly past the 1200ms deadline, then race with expiry scheduler.
        fakePaymentGateway.setChargeBehavior(req -> {
            try {
                Thread.sleep(1300);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return new PaymentGateway.ChargeResult(true, "gw-pay-race-" + req.orderId(), null);
        });

        ResponseEntity<OrderResponse> createdRes = placeOrder(product.id(), 4, "p3-race-key");
        assertThat(createdRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        UUID orderId = createdRes.getBody().id();

        awaitCondition(Duration.ofSeconds(15), "race settled in single final state", () -> {
            String status = jdbcTemplate.queryForObject(
                    "SELECT status FROM orders WHERE id = ?",
                    String.class,
                    orderId
            );
            if ("CONFIRMED".equals(status)) {
                Integer activity = jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM order_activity WHERE order_id = ?",
                        Integer.class,
                        orderId
                );
                return activity != null && activity == 1;
            }
            if ("EXPIRED".equals(status)) {
                Integer refunds = jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM payment_refunds WHERE order_id = ? AND status = 'REFUNDED'",
                        Integer.class,
                        orderId
                );
                return refunds != null && refunds == 1;
            }
            return false;
        });

        String finalOrderStatus = jdbcTemplate.queryForObject(
                "SELECT status FROM orders WHERE id = ?",
                String.class,
                orderId
        );
        Integer finalStock = jdbcTemplate.queryForObject(
                "SELECT available_quantity FROM inventory WHERE product_id = ?",
                Integer.class,
                product.id()
        );
        Integer activityCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM order_activity WHERE order_id = ?",
                Integer.class,
                orderId
        );
        Integer refundCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM payment_refunds WHERE order_id = ?",
                Integer.class,
                orderId
        );

        assertThat(barrierFailure.get()).isNull();
        assertThat(consumerWaiting.get()).isFalse();
        assertThat(schedulerWaiting.get()).isFalse();
        assertThat(finalOrderStatus).isEqualTo("EXPIRED");
        assertThat(finalStock).isEqualTo(10);
        assertThat(activityCount).isZero();
        assertThat(refundCount).isEqualTo(1);
    }

    @Test
    void orderConfirmedBeforeDeadlineIsNeverExpiredAfterwardsAndStockStaysReserved() throws Exception {
        ProductResponse product = createProductAndAddStock("P3-CONFIRMED-NO-EXPIRE", 10);

        AtomicInteger postDeadlineSchedulerRuns = new AtomicInteger(0);
        AtomicBoolean deadlinePassed = new AtomicBoolean(false);
        doAnswer(invocation -> {
            Object res = invocation.callRealMethod();
            if (deadlinePassed.get()) {
                postDeadlineSchedulerRuns.incrementAndGet();
            }
            return res;
        }).when(orderExpiryScheduler).scheduledExpireOrders();

        ResponseEntity<OrderResponse> createdRes = placeOrder(product.id(), 3, "p3-confirmed-before-deadline");
        assertThat(createdRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(createdRes.getBody().status()).isEqualTo(OrderStatus.PENDING_PAYMENT);
        UUID orderId = createdRes.getBody().id();

        awaitCondition(Duration.ofSeconds(10), "order confirmed before deadline", () -> {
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

        awaitCondition(Duration.ofSeconds(5), "PostgreSQL clock passes order payment deadline", () -> {
            Integer past = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM orders WHERE id = ? AND payment_deadline_at <= NOW()",
                    Integer.class,
                    orderId
            );
            return past != null && past == 1;
        });

        deadlinePassed.set(true);
        awaitCondition(Duration.ofSeconds(5), "expiry scheduler polls after deadline passed",
                () -> postDeadlineSchedulerRuns.get() >= 3);
        assertThat(orderSagaService.expireTimedOutOrders(50)).isZero();

        String statusAfterDeadline = jdbcTemplate.queryForObject(
                "SELECT status FROM orders WHERE id = ?",
                String.class,
                orderId
        );
        Integer stockAfterDeadline = jdbcTemplate.queryForObject(
                "SELECT available_quantity FROM inventory WHERE product_id = ?",
                Integer.class,
                product.id()
        );
        Integer refundRows = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM payment_refunds WHERE order_id = ?",
                Integer.class,
                orderId
        );
        String paymentStatus = jdbcTemplate.queryForObject(
                "SELECT status FROM payments WHERE order_id = ?",
                String.class,
                orderId
        );

        assertThat(statusAfterDeadline).isEqualTo("CONFIRMED");
        assertThat(stockAfterDeadline).isEqualTo(7);
        assertThat(refundRows).isZero();
        assertThat(paymentStatus).isEqualTo("SUCCEEDED");
    }
}

package com.dibskart;

import com.dibskart.order.OrderExpiryScheduler;
import com.dibskart.order.OrderPaymentResultsConsumer;
import com.dibskart.order.OrderResponse;
import com.dibskart.order.OrderStatus;
import com.dibskart.payment.PaymentGateway;
import com.dibskart.product.ProductResponse;
import org.junit.jupiter.api.Test;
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

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;

@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@TestPropertySource(properties = {
        "dibskart.payment.timeout-ms=1200",
        "dibskart.payment.expiry-poll-interval-ms=100"
})
class Phase3PaymentTimeoutAndRaceIntegrationTest extends AbstractPhase2IntegrationTest {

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
        AtomicBoolean raceArmed = new AtomicBoolean(true);

        doAnswer(invocation -> {
            if (raceArmed.get()) {
                try {
                    raceBarrier.await(10, TimeUnit.SECONDS);
                } catch (Exception ignored) {
                }
            }
            return invocation.callRealMethod();
        }).when(orderPaymentResultsConsumer).onMessage(any());

        doAnswer(invocation -> {
            if (raceArmed.get()) {
                Integer eligible = jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM orders WHERE status = 'PENDING_PAYMENT' AND payment_deadline_at <= NOW()",
                        Integer.class
                );
                if (eligible != null && eligible > 0) {
                    try {
                        raceBarrier.await(10, TimeUnit.SECONDS);
                    } catch (Exception ignored) {
                    }
                    raceArmed.set(false);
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

        assertThat(finalOrderStatus).isEqualTo("EXPIRED");
        assertThat(finalStock).isEqualTo(10);
        assertThat(activityCount).isZero();
        assertThat(refundCount).isEqualTo(1);
    }
}

package com.dibskart;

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
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;

@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@TestPropertySource(properties = {
        "dibskart.payment.timeout-ms=60000",
        "dibskart.payment.expiry-scheduler-enabled=false",
        "dibskart.payment.recovery-scheduler-enabled=false"
})
class Phase3PaymentRaceIntegrationTest extends AbstractPhase2IntegrationTest {

    @Autowired
    private OrderSagaService orderSagaService;

    @MockitoSpyBean
    private OrderPaymentResultsConsumer orderPaymentResultsConsumer;

    @Test
    void paymentSuccessRacingWithExpiryYieldsOneConsistentFinalStateAndStock() throws Exception {
        ProductResponse product = createProductAndAddStock("P3-RACE", 10);

        CyclicBarrier raceBarrier = new CyclicBarrier(2);
        AtomicBoolean consumerWaiting = new AtomicBoolean(true);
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

        CountDownLatch chargeEntered = new CountDownLatch(1);
        CountDownLatch allowChargeReturn = new CountDownLatch(1);
        fakePaymentGateway.setChargeBehavior(req -> {
            chargeEntered.countDown();
            try {
                allowChargeReturn.await(15, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return new PaymentGateway.ChargeResult(true, "gw-pay-race-" + req.orderId(), null);
        });

        UUID orderId;
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            ResponseEntity<OrderResponse> createdRes = placeOrder(product.id(), 4, "p3-race-key");
            assertThat(createdRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            assertThat(createdRes.getBody().status()).isEqualTo(OrderStatus.PENDING_PAYMENT);
            orderId = createdRes.getBody().id();

            assertThat(chargeEntered.await(10, TimeUnit.SECONDS)).isTrue();

            // Move deadline into the past in PostgreSQL before releasing payment success, then race expiry vs consumer.
            jdbcTemplate.update(
                    "UPDATE orders SET payment_deadline_at = NOW() - INTERVAL '5 seconds' WHERE id = ?",
                    orderId
            );

            Future<Integer> expiryFuture = executor.submit(() -> {
                raceBarrier.await(10, TimeUnit.SECONDS);
                return orderSagaService.expireTimedOutOrders(50);
            });

            allowChargeReturn.countDown();
            expiryFuture.get(15, TimeUnit.SECONDS);
        } finally {
            allowChargeReturn.countDown();
        }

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
        assertThat(finalOrderStatus).isEqualTo("EXPIRED");
        assertThat(finalStock).isEqualTo(10);
        assertThat(activityCount).isZero();
        assertThat(refundCount).isEqualTo(1);
    }
}

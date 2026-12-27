package com.dibskart;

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

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@TestPropertySource(properties = {
        "dibskart.payment.timeout-ms=60000",
        "dibskart.payment.expiry-poll-interval-ms=100",
        "dibskart.payment.recovery-scheduler-enabled=false"
})
class Phase3PaymentTimeoutAndRaceIntegrationTest extends AbstractPhase2IntegrationTest {

    @Autowired
    private OrderSagaService orderSagaService;

    @Test
    void timeoutExpiresOrderAndReleasesStockWithoutOrderConfirmed() throws Exception {
        ProductResponse product = createProductAndAddStock("P3-TIMEOUT", 10);

        CountDownLatch chargeEntered = new CountDownLatch(1);
        CountDownLatch allowChargeToFinish = new CountDownLatch(1);
        fakePaymentGateway.setChargeBehavior(req -> {
            chargeEntered.countDown();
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

            assertThat(chargeEntered.await(10, TimeUnit.SECONDS)).isTrue();
            jdbcTemplate.update(
                    "UPDATE orders SET payment_deadline_at = NOW() - INTERVAL '5 seconds' WHERE id = ?",
                    orderId
            );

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
    void orderConfirmedBeforeDeadlineIsNeverExpiredAfterwardsAndStockStaysReserved() throws Exception {
        ProductResponse product = createProductAndAddStock("P3-CONFIRMED-NO-EXPIRE", 10);
        ProductResponse controlProduct = createProductAndAddStock("P3-CONTROL-EXPIRE", 5);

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

        jdbcTemplate.update(
                "UPDATE orders SET payment_deadline_at = NOW() - INTERVAL '5 seconds' WHERE id = ?",
                orderId
        );

        awaitCondition(Duration.ofSeconds(5), "PostgreSQL clock passes order payment deadline", () -> {
            Integer past = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM orders WHERE id = ? AND payment_deadline_at <= NOW()",
                    Integer.class,
                    orderId
            );
            return past != null && past == 1;
        });

        // Place a control order whose charge is blocked until it expires; its transition to EXPIRED proves
        // the real OrderExpiryScheduler ran after the first order's deadline had already passed.
        CountDownLatch controlChargeEntered = new CountDownLatch(1);
        CountDownLatch allowControlCharge = new CountDownLatch(1);
        fakePaymentGateway.setChargeBehavior(req -> {
            controlChargeEntered.countDown();
            try {
                allowControlCharge.await(15, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return new PaymentGateway.ChargeResult(false, null, "CONTROL_TIMEOUT");
        });

        try {
            ResponseEntity<OrderResponse> controlRes = placeOrder(controlProduct.id(), 1, "p3-control-expire-key");
            assertThat(controlRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            UUID controlOrderId = controlRes.getBody().id();

            assertThat(controlChargeEntered.await(10, TimeUnit.SECONDS)).isTrue();
            jdbcTemplate.update(
                    "UPDATE orders SET payment_deadline_at = NOW() - INTERVAL '5 seconds' WHERE id = ?",
                    controlOrderId
            );

            awaitCondition(Duration.ofSeconds(10), "control order expired by scheduler after confirmed order deadline", () -> {
                String status = jdbcTemplate.queryForObject(
                        "SELECT status FROM orders WHERE id = ?",
                        String.class,
                        controlOrderId
                );
                return "EXPIRED".equals(status);
            });
        } finally {
            allowControlCharge.countDown();
        }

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

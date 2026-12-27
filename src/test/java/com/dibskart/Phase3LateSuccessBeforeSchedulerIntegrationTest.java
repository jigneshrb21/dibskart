package com.dibskart;

import com.dibskart.order.OrderResponse;
import com.dibskart.order.OrderStatus;
import com.dibskart.payment.PaymentGateway;
import com.dibskart.product.ProductResponse;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

import java.time.Duration;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@TestPropertySource(properties = {
        "dibskart.payment.timeout-ms=800",
        "dibskart.payment.expiry-scheduler-enabled=false",
        "dibskart.payment.recovery-scheduler-enabled=false"
})
class Phase3LateSuccessBeforeSchedulerIntegrationTest extends AbstractPhase2IntegrationTest {

    @Test
    void successArrivingAfterDeadlineBeforeSchedulerRunsExpiresOrderReleasesStockAndRefunds() throws Exception {
        ProductResponse product = createProductAndAddStock("P3-LATE-BEFORE-SCHED", 10);

        // Ensure charge takes longer than the 800ms deadline while expiry scheduler is disabled.
        fakePaymentGateway.setChargeBehavior(req -> {
            try {
                Thread.sleep(1100);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return new PaymentGateway.ChargeResult(true, "gw-pay-late-sched-" + req.orderId(), null);
        });

        ResponseEntity<OrderResponse> createdRes = placeOrder(product.id(), 3, "p3-late-before-sched-key");
        assertThat(createdRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(createdRes.getBody().status()).isEqualTo(OrderStatus.PENDING_PAYMENT);
        UUID orderId = createdRes.getBody().id();

        awaitCondition(Duration.ofSeconds(15), "order expired, stock released, and refund completed", () -> {
            String orderStatus = jdbcTemplate.queryForObject(
                    "SELECT status FROM orders WHERE id = ?",
                    String.class,
                    orderId
            );
            Integer succeededOrRefundedPayment = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM payments WHERE order_id = ? AND status = 'REFUNDED'",
                    Integer.class,
                    orderId
            );
            Integer refundRows = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM payment_refunds WHERE order_id = ? AND status = 'REFUNDED'",
                    Integer.class,
                    orderId
            );
            Integer stock = jdbcTemplate.queryForObject(
                    "SELECT available_quantity FROM inventory WHERE product_id = ?",
                    Integer.class,
                    product.id()
            );
            return "EXPIRED".equals(orderStatus)
                    && succeededOrRefundedPayment != null && succeededOrRefundedPayment == 1
                    && refundRows != null && refundRows == 1
                    && stock != null && stock == 10;
        });

        Integer confirmedOutbox = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = ? AND event_type = 'OrderConfirmed'",
                Integer.class,
                orderId
        );
        Integer activityCount = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM order_activity WHERE order_id = ?",
                Integer.class,
                orderId
        );
        assertThat(confirmedOutbox).isZero();
        assertThat(activityCount).isZero();
    }
}

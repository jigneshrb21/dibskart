package com.dibskart.order;

import org.hibernate.exception.ConstraintViolationException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.dao.DataIntegrityViolationException;

import java.sql.SQLException;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class OrderServiceUnitTest {

    @Mock
    private OrderTransactionService orderTransactionService;

    private OrderService orderService;

    @BeforeEach
    void setUp() {
        orderService = new OrderService(orderTransactionService);
    }

    @Test
    void dataIntegrityViolationOnIdempotencyConstraintReplaysCommittedOrder() {
        UUID productId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        String key = "idem-replay-key";
        PlaceOrderRequest request = new PlaceOrderRequest(productId, 2);

        Instant deadline = Instant.now().plusSeconds(60);
        OrderEntity committed = new OrderEntity(
                orderId,
                productId,
                2,
                1500L,
                3000L,
                "USD",
                key,
                hash(productId, 2),
                deadline
        );
        committed.confirm();

        OrderResponse mapped = new OrderResponse(
                orderId,
                productId,
                2,
                1500L,
                3000L,
                "USD",
                OrderStatus.CONFIRMED,
                deadline,
                committed.getCreatedAt(),
                committed.getUpdatedAt()
        );

        ConstraintViolationException hce = new ConstraintViolationException(
                "duplicate key",
                new SQLException("duplicate key"),
                OrderService.IDEMPOTENCY_CONSTRAINT_NAME
        );
        DataIntegrityViolationException dive = new DataIntegrityViolationException("constraint violation", hce);

        when(orderTransactionService.findByIdempotencyKey(key))
                .thenReturn(Optional.empty())
                .thenReturn(Optional.of(committed));
        when(orderTransactionService.createPendingOrder(eq(key), any(), eq(request)))
                .thenThrow(dive);
        when(orderTransactionService.toResponse(committed)).thenReturn(mapped);

        OrderPlacementResult result = orderService.placeOrder(key, request);

        assertThat(result.created()).isFalse();
        assertThat(result.order().id()).isEqualTo(orderId);
    }

    @Test
    void dataIntegrityViolationOnDifferentConstraintIsNotTreatedAsReplay() {
        UUID productId = UUID.randomUUID();
        String key = "idem-other-constraint";
        PlaceOrderRequest request = new PlaceOrderRequest(productId, 1);

        ConstraintViolationException otherConstraint = new ConstraintViolationException(
                "other constraint",
                new SQLException("other constraint"),
                "orders_product_id_fkey"
        );
        DataIntegrityViolationException dive = new DataIntegrityViolationException("fk violation", otherConstraint);

        when(orderTransactionService.findByIdempotencyKey(key)).thenReturn(Optional.empty());
        when(orderTransactionService.createPendingOrder(eq(key), any(), eq(request)))
                .thenThrow(dive);

        assertThatThrownBy(() -> orderService.placeOrder(key, request))
                .isSameAs(dive);
    }

    @Test
    void dataIntegrityViolationWithoutConstraintNameIsRethrown() {
        UUID productId = UUID.randomUUID();
        String key = "idem-no-constraint-name";
        PlaceOrderRequest request = new PlaceOrderRequest(productId, 1);

        DataIntegrityViolationException dive = new DataIntegrityViolationException("generic error");

        when(orderTransactionService.findByIdempotencyKey(key)).thenReturn(Optional.empty());
        when(orderTransactionService.createPendingOrder(eq(key), any(), eq(request)))
                .thenThrow(dive);

        assertThatThrownBy(() -> orderService.placeOrder(key, request))
                .isSameAs(dive);
    }

    @Test
    void blankOrOversizedIdempotencyKeyIsRejected() {
        PlaceOrderRequest request = new PlaceOrderRequest(UUID.randomUUID(), 1);

        assertThatThrownBy(() -> orderService.placeOrder("   ", request))
                .isInstanceOf(InvalidIdempotencyKeyException.class);
        assertThatThrownBy(() -> orderService.placeOrder("x".repeat(129), request))
                .isInstanceOf(InvalidIdempotencyKeyException.class);
    }

    private String hash(UUID productId, int quantity) {
        try {
            var digest = java.security.MessageDigest.getInstance("SHA-256");
            byte[] bytes = digest.digest((productId + ":" + quantity).getBytes(java.nio.charset.StandardCharsets.UTF_8));
            return java.util.HexFormat.of().formatHex(bytes);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}

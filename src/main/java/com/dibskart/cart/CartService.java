package com.dibskart.cart;

import com.dibskart.common.error.ConstraintViolations;
import com.dibskart.order.OrderPlacementResult;
import com.dibskart.order.OrderResponse;
import com.dibskart.order.OrderService;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;

import java.util.Optional;
import java.util.UUID;

@Service
public class CartService {

    static final String CART_CHECKOUT_HASH = OrderService.sha256("CART_CHECKOUT");

    private final CartTransactionService cartTransactionService;
    private final OrderService orderService;

    CartService(CartTransactionService cartTransactionService, OrderService orderService) {
        this.cartTransactionService = cartTransactionService;
        this.orderService = orderService;
    }

    public CartResponse getCart(UUID userId) {
        requireUserId(userId);
        return cartTransactionService.getCart(userId);
    }

    public CartResponse setItemQuantity(UUID userId, UUID productId, int quantity) {
        requireUserId(userId);
        return cartTransactionService.setItemQuantity(userId, productId, quantity);
    }

    public CartResponse removeItem(UUID userId, UUID productId) {
        requireUserId(userId);
        return cartTransactionService.removeItem(userId, productId);
    }

    public void clearCart(UUID userId) {
        requireUserId(userId);
        cartTransactionService.clearCart(userId);
    }

    public OrderPlacementResult checkout(UUID userId, String rawIdempotencyKey) {
        requireUserId(userId);
        String idempotencyKey = orderService.normalizeAndValidateIdempotencyKey(rawIdempotencyKey);

        Optional<OrderResponse> existing = orderService.findReplayOrder(userId, idempotencyKey, CART_CHECKOUT_HASH);
        if (existing.isPresent()) {
            return new OrderPlacementResult(existing.get(), false);
        }

        try {
            return cartTransactionService.checkoutInTransaction(userId, idempotencyKey, CART_CHECKOUT_HASH);
        } catch (DataIntegrityViolationException ex) {
            if (!ConstraintViolations.hasConstraint(ex, OrderService.IDEMPOTENCY_CONSTRAINT_NAME)) {
                throw ex;
            }
            // Read the committed order in a fresh read-only transaction after checkout TX rolled back.
            OrderResponse committed = orderService.findReplayOrder(userId, idempotencyKey, CART_CHECKOUT_HASH)
                    .orElseThrow(() -> ex);
            return new OrderPlacementResult(committed, false);
        }
    }

    private void requireUserId(UUID userId) {
        if (userId == null) {
            throw new IllegalArgumentException("Authenticated userId is required");
        }
    }
}

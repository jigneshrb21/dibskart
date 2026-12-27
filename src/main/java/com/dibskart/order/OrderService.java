package com.dibskart.order;

import com.dibskart.common.error.ConstraintViolations;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Optional;
import java.util.UUID;

@Service
public class OrderService {

    public static final int MAX_ORDER_QUANTITY = 1_000;
    public static final int MAX_IDEMPOTENCY_KEY_LENGTH = 128;
    static final String IDEMPOTENCY_CONSTRAINT_NAME = "uk_orders_user_id_idempotency_key";

    private final OrderTransactionService orderTransactionService;

    OrderService(OrderTransactionService orderTransactionService) {
        this.orderTransactionService = orderTransactionService;
    }

    public OrderPlacementResult placeOrder(UUID userId, String rawIdempotencyKey, PlaceOrderRequest request) {
        if (userId == null) {
            throw new IllegalArgumentException("Authenticated userId is required");
        }
        String idempotencyKey = normalizeAndValidateIdempotencyKey(rawIdempotencyKey);
        if (request.quantity() < 1 || request.quantity() > MAX_ORDER_QUANTITY) {
            throw new IllegalArgumentException("Order quantity out of allowed bounds: " + request.quantity());
        }

        String requestHash = computeRequestHash(request.productId(), request.quantity());

        Optional<OrderEntity> existing = orderTransactionService.findByUserIdAndIdempotencyKey(userId, idempotencyKey);
        if (existing.isPresent()) {
            return new OrderPlacementResult(verifyAndMapReplay(existing.get(), idempotencyKey, requestHash), false);
        }

        try {
            OrderResponse created = orderTransactionService.createPendingOrder(
                    userId,
                    idempotencyKey,
                    requestHash,
                    request
            );
            return new OrderPlacementResult(created, true);
        } catch (DataIntegrityViolationException ex) {
            if (!ConstraintViolations.hasConstraint(ex, IDEMPOTENCY_CONSTRAINT_NAME)) {
                throw ex;
            }
            OrderEntity committed = orderTransactionService.findByUserIdAndIdempotencyKey(userId, idempotencyKey)
                    .orElseThrow(() -> ex);
            return new OrderPlacementResult(verifyAndMapReplay(committed, idempotencyKey, requestHash), false);
        }
    }

    public OrderResponse getOrder(UUID userId, UUID orderId) {
        if (userId == null) {
            throw new IllegalArgumentException("Authenticated userId is required");
        }
        return orderTransactionService.getOrder(userId, orderId);
    }

    private OrderResponse verifyAndMapReplay(OrderEntity existing, String idempotencyKey, String requestHash) {
        if (!existing.getRequestHash().equals(requestHash)) {
            throw new IdempotencyConflictException(idempotencyKey);
        }
        return orderTransactionService.toResponse(existing);
    }

    private String normalizeAndValidateIdempotencyKey(String rawKey) {
        if (rawKey == null || rawKey.isBlank()) {
            throw new InvalidIdempotencyKeyException("Idempotency-Key header must not be blank");
        }
        String trimmed = rawKey.trim();
        if (trimmed.length() > MAX_IDEMPOTENCY_KEY_LENGTH) {
            throw new InvalidIdempotencyKeyException(
                    "Idempotency-Key header must not exceed " + MAX_IDEMPOTENCY_KEY_LENGTH + " characters"
            );
        }
        return trimmed;
    }

    private String computeRequestHash(UUID productId, int quantity) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest((productId + ":" + quantity).getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 algorithm unavailable", ex);
        }
    }
}

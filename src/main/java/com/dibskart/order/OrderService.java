package com.dibskart.order;

import com.dibskart.common.error.ConstraintViolations;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

@Service
public class OrderService {

    public static final int MAX_DISTINCT_ITEMS_PER_ORDER = 50;
    public static final int MAX_ORDER_QUANTITY = 1_000;
    public static final int MAX_IDEMPOTENCY_KEY_LENGTH = 128;
    public static final int DEFAULT_PAGE_SIZE = 20;
    public static final int MAX_PAGE_SIZE = 100;
    public static final int MAX_PAGE_OFFSET = 10_000;
    public static final String IDEMPOTENCY_CONSTRAINT_NAME = "uk_orders_user_id_idempotency_key";

    private final OrderTransactionService orderTransactionService;

    OrderService(OrderTransactionService orderTransactionService) {
        this.orderTransactionService = orderTransactionService;
    }

    public OrderPlacementResult placeOrder(UUID userId, String rawIdempotencyKey, PlaceOrderRequest request) {
        if (userId == null) {
            throw new IllegalArgumentException("Authenticated userId is required");
        }
        String idempotencyKey = normalizeAndValidateIdempotencyKey(rawIdempotencyKey);
        validateRequestItems(request);

        String requestHash = computeItemsRequestHash(request.items());

        Optional<OrderEntity> existing = orderTransactionService.findByUserIdAndIdempotencyKey(userId, idempotencyKey);
        if (existing.isPresent()) {
            return new OrderPlacementResult(
                    orderTransactionService.verifyAndMapReplay(existing.get(), idempotencyKey, requestHash),
                    false
            );
        }

        try {
            OrderResponse created = orderTransactionService.createPendingOrder(
                    userId,
                    idempotencyKey,
                    requestHash,
                    request.items()
            );
            return new OrderPlacementResult(created, true);
        } catch (DataIntegrityViolationException ex) {
            if (!ConstraintViolations.hasConstraint(ex, IDEMPOTENCY_CONSTRAINT_NAME)) {
                throw ex;
            }
            OrderEntity committed = orderTransactionService.findByUserIdAndIdempotencyKey(userId, idempotencyKey)
                    .orElseThrow(() -> ex);
            return new OrderPlacementResult(
                    orderTransactionService.verifyAndMapReplay(committed, idempotencyKey, requestHash),
                    false
            );
        }
    }

    public Optional<OrderResponse> findReplayOrder(UUID userId, String normalizedIdempotencyKey, String expectedHash) {
        return orderTransactionService.findReplayOrder(userId, normalizedIdempotencyKey, expectedHash);
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public Optional<OrderResponse> findReplayOrderInCurrentTx(
            UUID userId,
            String normalizedIdempotencyKey,
            String expectedHash
    ) {
        return orderTransactionService.findReplayOrderInCurrentTx(userId, normalizedIdempotencyKey, expectedHash);
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public OrderResponse createOrderInCurrentTransaction(
            UUID userId,
            String normalizedIdempotencyKey,
            String requestHash,
            List<PlaceOrderRequest.OrderItemRequest> items
    ) {
        return orderTransactionService.createPendingOrderInCurrentTx(
                userId,
                normalizedIdempotencyKey,
                requestHash,
                items
        );
    }

    public OrderResponse getOrder(UUID userId, UUID orderId) {
        if (userId == null) {
            throw new IllegalArgumentException("Authenticated userId is required");
        }
        return orderTransactionService.getOrder(userId, orderId);
    }

    public OrderPageResponse listOrders(UUID userId, int page, int size) {
        if (userId == null) {
            throw new IllegalArgumentException("Authenticated userId is required");
        }
        if (page < 0) {
            throw new InvalidOrderQueryException("page must be >= 0");
        }
        if (size < 1 || size > MAX_PAGE_SIZE) {
            throw new InvalidOrderQueryException("size must be between 1 and " + MAX_PAGE_SIZE);
        }
        long offset = (long) page * (long) size;
        if (offset > MAX_PAGE_OFFSET) {
            throw new InvalidOrderQueryException(
                    "Requested page offset (" + offset + ") exceeds maximum allowed depth of " + MAX_PAGE_OFFSET
            );
        }
        return orderTransactionService.listOrders(userId, page, size);
    }

    public String normalizeAndValidateIdempotencyKey(String rawKey) {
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

    public static String sha256(String input) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(input.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(hash);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 algorithm unavailable", ex);
        }
    }

    private void validateRequestItems(PlaceOrderRequest request) {
        if (request == null || request.items() == null || request.items().isEmpty()) {
            throw new InvalidOrderRequestException("Order must contain at least one item");
        }
        if (request.items().size() > MAX_DISTINCT_ITEMS_PER_ORDER) {
            throw new InvalidOrderRequestException(
                    "Order cannot contain more than " + MAX_DISTINCT_ITEMS_PER_ORDER + " distinct items"
            );
        }
        Set<UUID> seen = new HashSet<>();
        for (PlaceOrderRequest.OrderItemRequest item : request.items()) {
            if (item == null || item.productId() == null || item.quantity() == null) {
                throw new InvalidOrderRequestException("Each order item requires productId and quantity");
            }
            if (item.quantity() < 1 || item.quantity() > MAX_ORDER_QUANTITY) {
                throw new InvalidOrderRequestException("Order quantity out of allowed bounds: " + item.quantity());
            }
            if (!seen.add(item.productId())) {
                throw new InvalidOrderRequestException("Duplicate productId in order items: " + item.productId());
            }
        }
    }

    private String computeItemsRequestHash(List<PlaceOrderRequest.OrderItemRequest> items) {
        List<PlaceOrderRequest.OrderItemRequest> sorted = items.stream()
                .sorted(Comparator.comparing(item -> item.productId().toString()))
                .toList();
        // Keep byte-for-byte legacy request hash compatibility for single-item orders.
        if (sorted.size() == 1) {
            PlaceOrderRequest.OrderItemRequest single = sorted.get(0);
            return sha256(single.productId() + ":" + single.quantity());
        }
        String canonical = sorted.stream()
                .map(item -> item.productId() + ":" + item.quantity())
                .reduce((a, b) -> a + ";" + b)
                .orElse("");
        return sha256(canonical);
    }
}

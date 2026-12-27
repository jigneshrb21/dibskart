package com.dibskart.order;

import java.time.Instant;
import java.util.UUID;

public record OrderResponse(
        UUID id,
        UUID userId,
        UUID productId,
        int quantity,
        long unitPriceCents,
        long totalPriceCents,
        String currency,
        OrderStatus status,
        Instant paymentDeadlineAt,
        Instant createdAt,
        Instant updatedAt
) {
}

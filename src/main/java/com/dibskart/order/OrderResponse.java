package com.dibskart.order;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record OrderResponse(
        UUID id,
        UUID userId,
        List<OrderItemResponse> items,
        int totalQuantity,
        long totalPriceCents,
        String currency,
        OrderStatus status,
        Instant paymentDeadlineAt,
        Instant createdAt,
        Instant updatedAt
) {
    public record OrderItemResponse(
            UUID productId,
            int quantity,
            long unitPriceCents,
            long lineTotalCents,
            String currency
    ) {
    }
}

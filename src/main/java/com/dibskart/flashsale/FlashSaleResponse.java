package com.dibskart.flashsale;

import java.time.Instant;
import java.util.UUID;

public record FlashSaleResponse(
        UUID id,
        UUID productId,
        long salePriceCents,
        String currency,
        Instant startsAt,
        Instant endsAt,
        int saleQuantity,
        int reservedQuantity,
        int remainingQuantity,
        int perUserLimit,
        FlashSaleStatus status,
        Instant createdAt,
        Instant updatedAt
) {
}

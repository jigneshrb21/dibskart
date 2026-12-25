package com.dibskart.inventory;

import java.time.Instant;
import java.util.UUID;

public record StockResponse(
        UUID productId,
        int availableQuantity,
        long version,
        Instant updatedAt
) {
}

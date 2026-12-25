package com.dibskart.product;

import java.time.Instant;
import java.util.UUID;

public record ProductSnapshot(
        UUID id,
        String sku,
        String name,
        String description,
        long priceCents,
        String currency,
        Instant createdAt,
        Instant updatedAt
) {
}

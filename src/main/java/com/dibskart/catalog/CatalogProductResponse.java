package com.dibskart.catalog;

import java.time.Instant;
import java.util.UUID;

public record CatalogProductResponse(
        UUID id,
        String sku,
        String name,
        String description,
        long priceCents,
        String currency,
        boolean inStock,
        Instant createdAt,
        Instant updatedAt
) {
}

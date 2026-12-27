package com.dibskart.flashsale;

import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

import java.time.Instant;
import java.util.UUID;

public record CreateFlashSaleRequest(
        @NotNull(message = "productId is required")
        UUID productId,

        @NotNull(message = "salePriceCents is required")
        @Min(value = 1, message = "salePriceCents must be at least 1")
        Long salePriceCents,

        @NotNull(message = "startsAt is required")
        Instant startsAt,

        @NotNull(message = "endsAt is required")
        Instant endsAt,

        @NotNull(message = "saleQuantity is required")
        @Min(value = 1, message = "saleQuantity must be at least 1")
        Integer saleQuantity,

        @NotNull(message = "perUserLimit is required")
        @Min(value = 1, message = "perUserLimit must be at least 1")
        Integer perUserLimit
) {
}

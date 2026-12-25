package com.dibskart.product;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

public record CreateProductRequest(
        @NotBlank(message = "sku must not be blank")
        @Size(max = 64, message = "sku must not exceed 64 characters")
        String sku,

        @NotBlank(message = "name must not be blank")
        @Size(max = 255, message = "name must not exceed 255 characters")
        String name,

        @Size(max = 2000, message = "description must not exceed 2000 characters")
        String description,

        @NotNull(message = "priceCents is required")
        @Min(value = 1, message = "priceCents must be at least 1")
        @Max(value = 1_000_000_000_000L, message = "priceCents must not exceed 1000000000000")
        Long priceCents,

        @NotBlank(message = "currency must not be blank")
        @Pattern(regexp = "^[A-Za-z]{3}$", message = "currency must be a 3-letter ISO code")
        String currency
) {
}

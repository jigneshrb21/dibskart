package com.dibskart.order;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

import java.util.UUID;

public record PlaceOrderRequest(
        @NotNull(message = "productId is required")
        UUID productId,

        @NotNull(message = "quantity is required")
        @Min(value = 1, message = "quantity must be at least 1")
        @Max(value = OrderService.MAX_ORDER_QUANTITY,
                message = "quantity must not exceed " + OrderService.MAX_ORDER_QUANTITY)
        Integer quantity
) {
}

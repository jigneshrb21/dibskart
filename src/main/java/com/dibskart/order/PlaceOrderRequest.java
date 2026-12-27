package com.dibskart.order;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;

import java.util.List;
import java.util.UUID;

public record PlaceOrderRequest(
        @NotEmpty(message = "items must not be empty")
        @Size(max = OrderService.MAX_DISTINCT_ITEMS_PER_ORDER,
                message = "items must not exceed " + OrderService.MAX_DISTINCT_ITEMS_PER_ORDER + " distinct items")
        @Valid
        List<OrderItemRequest> items
) {
    public record OrderItemRequest(
            @NotNull(message = "productId is required")
            UUID productId,

            @NotNull(message = "quantity is required")
            @Min(value = 1, message = "quantity must be at least 1")
            @Max(value = OrderService.MAX_ORDER_QUANTITY,
                    message = "quantity must not exceed " + OrderService.MAX_ORDER_QUANTITY)
            Integer quantity
    ) {
    }
}

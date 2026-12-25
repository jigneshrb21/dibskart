package com.dibskart.inventory;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

public record AddStockRequest(
        @NotNull(message = "quantity is required")
        @Min(value = 1, message = "quantity must be at least 1")
        @Max(value = InventoryService.MAX_STOCK_ADDITION,
                message = "quantity must not exceed " + InventoryService.MAX_STOCK_ADDITION)
        Integer quantity
) {
}

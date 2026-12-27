package com.dibskart.cart;

import java.util.List;
import java.util.UUID;

public record CartResponse(
        UUID userId,
        List<CartItemResponse> items,
        int distinctItems,
        int totalQuantity,
        String currency,
        long estimatedTotalCents
) {
    public record CartItemResponse(
            UUID productId,
            String sku,
            String name,
            int quantity,
            long unitPriceCents,
            long lineTotalCents,
            String currency,
            boolean inStock
    ) {
    }
}

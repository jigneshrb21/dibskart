package com.dibskart.order;

public record OrderPlacementResult(
        OrderResponse order,
        boolean created
) {
}

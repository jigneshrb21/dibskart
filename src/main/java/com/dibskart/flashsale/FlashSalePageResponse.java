package com.dibskart.flashsale;

import java.util.List;

public record FlashSalePageResponse(
        List<FlashSaleResponse> items,
        int page,
        int size,
        long totalElements,
        int totalPages,
        boolean hasNext,
        boolean hasPrevious
) {
}

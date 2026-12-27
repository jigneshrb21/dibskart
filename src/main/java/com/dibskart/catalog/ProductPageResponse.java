package com.dibskart.catalog;

import java.util.List;

public record ProductPageResponse(
        List<CatalogProductResponse> items,
        int page,
        int size,
        long totalElements,
        int totalPages,
        boolean hasNext,
        boolean hasPrevious
) {
}

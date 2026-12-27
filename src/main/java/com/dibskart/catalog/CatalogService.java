package com.dibskart.catalog;

import com.dibskart.inventory.InventoryService;
import com.dibskart.product.ProductService;
import com.dibskart.product.ProductSnapshot;
import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

@Service
public class CatalogService {

    public static final int DEFAULT_PAGE_SIZE = 20;
    public static final int MAX_PAGE_SIZE = 100;
    public static final int MAX_PAGE_OFFSET = 10_000;
    public static final int MAX_SEARCH_LENGTH = 255;

    private static final Map<String, String> ALLOWED_SORT_FIELDS = Map.of(
            "createdAt", "createdAt",
            "updatedAt", "updatedAt",
            "priceCents", "priceCents",
            "name", "name"
    );

    private final ProductService productService;
    private final InventoryService inventoryService;

    CatalogService(ProductService productService, InventoryService inventoryService) {
        this.productService = productService;
        this.inventoryService = inventoryService;
    }

    @Transactional(readOnly = true)
    public ProductPageResponse browseProducts(
            String q,
            Long minPrice,
            Long maxPrice,
            int page,
            int size,
            String rawSort
    ) {
        if (page < 0) {
            throw new InvalidCatalogQueryException("page must be >= 0");
        }
        if (size < 1 || size > MAX_PAGE_SIZE) {
            throw new InvalidCatalogQueryException("size must be between 1 and " + MAX_PAGE_SIZE);
        }
        long offset = (long) page * (long) size;
        if (offset > MAX_PAGE_OFFSET) {
            throw new InvalidCatalogQueryException(
                    "Requested page offset (" + offset + ") exceeds maximum allowed depth of " + MAX_PAGE_OFFSET
            );
        }
        if (minPrice != null && minPrice < 0) {
            throw new InvalidCatalogQueryException("minPrice must be >= 0");
        }
        if (maxPrice != null && maxPrice < 0) {
            throw new InvalidCatalogQueryException("maxPrice must be >= 0");
        }
        if (minPrice != null && maxPrice != null && minPrice > maxPrice) {
            throw new InvalidCatalogQueryException("minPrice must not exceed maxPrice");
        }

        String nameLikePattern = normalizeAndEscapeSearch(q);
        Sort sort = parseSort(rawSort);

        ProductService.ProductSearchPage searchPage = productService.searchProducts(
                nameLikePattern,
                minPrice,
                maxPrice,
                page,
                size,
                sort
        );

        List<UUID> productIds = searchPage.items().stream().map(ProductSnapshot::id).toList();
        Set<UUID> inStockIds = inventoryService.findInStockProductIds(productIds);

        List<CatalogProductResponse> items = searchPage.items().stream()
                .map(product -> toResponse(product, inStockIds.contains(product.id())))
                .toList();

        return new ProductPageResponse(
                items,
                searchPage.page(),
                searchPage.size(),
                searchPage.totalElements(),
                searchPage.totalPages(),
                searchPage.hasNext(),
                searchPage.hasPrevious()
        );
    }

    @Transactional(readOnly = true)
    public CatalogProductResponse getProduct(UUID productId) {
        ProductSnapshot product = productService.getRequiredProduct(productId);
        boolean inStock = inventoryService.isInStock(productId);
        return toResponse(product, inStock);
    }

    private String normalizeAndEscapeSearch(String q) {
        if (q == null) {
            return null;
        }
        for (int i = 0; i < q.length(); i++) {
            if (Character.isISOControl(q.charAt(i))) {
                throw new InvalidCatalogQueryException("q must not contain control characters");
            }
        }
        String trimmed = q.trim();
        if (trimmed.isEmpty()) {
            return null;
        }
        if (trimmed.length() > MAX_SEARCH_LENGTH) {
            throw new InvalidCatalogQueryException("q must not exceed " + MAX_SEARCH_LENGTH + " characters");
        }
        String lower = trimmed.toLowerCase(Locale.ROOT);
        String escaped = lower
                .replace("\\", "\\\\")
                .replace("%", "\\%")
                .replace("_", "\\_");
        return "%" + escaped + "%";
    }

    private Sort parseSort(String rawSort) {
        if (rawSort == null || rawSort.isBlank()) {
            return Sort.by(Sort.Direction.DESC, "createdAt").and(Sort.by(Sort.Direction.ASC, "id"));
        }
        String[] parts = rawSort.split(",", -1);
        if (parts.length > 2) {
            throw new InvalidCatalogQueryException("Invalid sort parameter: " + rawSort);
        }
        String requestedField = parts[0].trim();
        String mappedField = ALLOWED_SORT_FIELDS.get(requestedField);
        if (mappedField == null) {
            throw new InvalidCatalogQueryException("Unsupported sort field: " + requestedField);
        }

        Sort.Direction direction = Sort.Direction.ASC;
        if (parts.length == 2) {
            String rawDir = parts[1].trim().toLowerCase(Locale.ROOT);
            if ("asc".equals(rawDir)) {
                direction = Sort.Direction.ASC;
            } else if ("desc".equals(rawDir)) {
                direction = Sort.Direction.DESC;
            } else {
                throw new InvalidCatalogQueryException("Unsupported sort direction: " + parts[1].trim());
            }
        }

        return Sort.by(direction, mappedField).and(Sort.by(Sort.Direction.ASC, "id"));
    }

    private CatalogProductResponse toResponse(ProductSnapshot product, boolean inStock) {
        return new CatalogProductResponse(
                product.id(),
                product.sku(),
                product.name(),
                product.description(),
                product.priceCents(),
                product.currency(),
                inStock,
                product.createdAt(),
                product.updatedAt()
        );
    }
}

package com.dibskart.catalog;

import org.springframework.data.domain.Sort;
import org.springframework.stereotype.Service;

import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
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

    private final CatalogDbReader dbReader;
    private final CatalogCacheService cacheService;

    CatalogService(CatalogDbReader dbReader, CatalogCacheService cacheService) {
        this.dbReader = dbReader;
        this.cacheService = cacheService;
    }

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
        ParsedSort parsedSort = parseSort(rawSort);

        boolean cacheable = cacheService.isListCacheable(nameLikePattern, minPrice, maxPrice, page);
        OptionalLong version = cacheable ? cacheService.readListVersion() : OptionalLong.empty();
        if (version.isPresent()) {
            Optional<ProductPageResponse> cached = cacheService.getListPage(
                    version.getAsLong(),
                    page,
                    size,
                    parsedSort.field(),
                    parsedSort.direction()
            );
            if (cached.isPresent()) {
                return cached.get();
            }
        }

        ProductPageResponse response = dbReader.browseProducts(
                nameLikePattern,
                minPrice,
                maxPrice,
                page,
                size,
                parsedSort.sort()
        );
        if (version.isPresent()) {
            cacheService.putListPage(
                    version.getAsLong(),
                    page,
                    size,
                    parsedSort.field(),
                    parsedSort.direction(),
                    response
            );
        }
        return response;
    }

    public CatalogProductResponse getProduct(UUID productId) {
        OptionalLong version = cacheService.readDetailVersion(productId);
        if (version.isPresent()) {
            Optional<CatalogProductResponse> cached = cacheService.getDetail(version.getAsLong(), productId);
            if (cached.isPresent()) {
                return cached.get();
            }
        }

        CatalogProductResponse response = dbReader.getProduct(productId);
        if (version.isPresent()) {
            cacheService.putDetail(version.getAsLong(), productId, response);
        }
        return response;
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

    private ParsedSort parseSort(String rawSort) {
        if (rawSort == null || rawSort.isBlank()) {
            Sort sort = Sort.by(Sort.Direction.DESC, "createdAt").and(Sort.by(Sort.Direction.ASC, "id"));
            return new ParsedSort("createdAt", "desc", sort);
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
        String normalizedDir = "asc";
        if (parts.length == 2) {
            String rawDir = parts[1].trim().toLowerCase(Locale.ROOT);
            if ("asc".equals(rawDir)) {
                direction = Sort.Direction.ASC;
                normalizedDir = "asc";
            } else if ("desc".equals(rawDir)) {
                direction = Sort.Direction.DESC;
                normalizedDir = "desc";
            } else {
                throw new InvalidCatalogQueryException("Unsupported sort direction: " + parts[1].trim());
            }
        }

        Sort sort = Sort.by(direction, mappedField).and(Sort.by(Sort.Direction.ASC, "id"));
        return new ParsedSort(mappedField, normalizedDir, sort);
    }

    private record ParsedSort(String field, String direction, Sort sort) {
    }
}

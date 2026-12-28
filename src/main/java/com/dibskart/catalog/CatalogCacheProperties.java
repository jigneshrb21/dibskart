package com.dibskart.catalog;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "dibskart.cache.catalog")
public record CatalogCacheProperties(
        boolean enabled,
        long ttlSeconds,
        int maxCachedListPage
) {
}

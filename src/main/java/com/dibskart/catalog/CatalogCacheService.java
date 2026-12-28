package com.dibskart.catalog;

import com.dibskart.metrics.DibskartMetrics;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

@Service
class CatalogCacheService {

    static final String LIST_VERSION_KEY = "dibskart:cache:products:list:version";
    static final String LIST_KEY_PREFIX = "dibskart:cache:products:list:v";
    static final String DETAIL_VERSION_PREFIX = "dibskart:cache:products:detail:version:";
    static final String DETAIL_KEY_PREFIX = "dibskart:cache:products:detail:v";

    private static final Logger log = LoggerFactory.getLogger(CatalogCacheService.class);

    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper;
    private final CatalogCacheProperties properties;
    private final DibskartMetrics metrics;

    CatalogCacheService(
            StringRedisTemplate redisTemplate,
            ObjectMapper objectMapper,
            CatalogCacheProperties properties,
            DibskartMetrics metrics
    ) {
        if (properties.enabled() && properties.ttlSeconds() <= 0) {
            throw new IllegalStateException("dibskart.cache.catalog.ttl-seconds must be > 0 when enabled");
        }
        this.redisTemplate = redisTemplate;
        this.objectMapper = objectMapper;
        this.properties = properties;
        this.metrics = metrics;
    }

    boolean isEnabled() {
        return properties.enabled();
    }

    boolean isListCacheable(String normalizedSearch, Long minPrice, Long maxPrice, int page) {
        return properties.enabled()
                && normalizedSearch == null
                && minPrice == null
                && maxPrice == null
                && page >= 0
                && page <= properties.maxCachedListPage();
    }

    OptionalLong readListVersion() {
        if (!properties.enabled()) {
            return OptionalLong.empty();
        }
        return readVersion(LIST_VERSION_KEY);
    }

    OptionalLong readDetailVersion(UUID productId) {
        if (!properties.enabled()) {
            return OptionalLong.empty();
        }
        return readVersion(DETAIL_VERSION_PREFIX + productId);
    }

    Optional<ProductPageResponse> getListPage(
            long version,
            int page,
            int size,
            String sortField,
            String sortDirection
    ) {
        if (!properties.enabled()) {
            return Optional.empty();
        }
        String key = buildListKey(version, page, size, sortField, sortDirection);
        return readJson("list", key, ProductPageResponse.class);
    }

    void putListPage(
            long version,
            int page,
            int size,
            String sortField,
            String sortDirection,
            ProductPageResponse response
    ) {
        if (!properties.enabled() || response == null) {
            return;
        }
        String key = buildListKey(version, page, size, sortField, sortDirection);
        writeJson(key, response);
    }

    Optional<CatalogProductResponse> getDetail(long version, UUID productId) {
        if (!properties.enabled()) {
            return Optional.empty();
        }
        String key = buildDetailKey(version, productId);
        return readJson("detail", key, CatalogProductResponse.class);
    }

    void putDetail(long version, UUID productId, CatalogProductResponse response) {
        if (!properties.enabled() || response == null) {
            return;
        }
        String key = buildDetailKey(version, productId);
        writeJson(key, response);
    }

    void evictAfterCommit(UUID productId) {
        if (!properties.enabled()) {
            return;
        }
        try {
            if (productId != null) {
                redisTemplate.opsForValue().increment(DETAIL_VERSION_PREFIX + productId);
            }
            redisTemplate.opsForValue().increment(LIST_VERSION_KEY);
        } catch (RuntimeException ex) {
            metrics.recordRedisFallback("catalog_cache", "evict");
            log.warn("Redis catalog cache eviction failed for product {}: {}", productId, ex.getMessage());
        }
    }

    String buildListKey(long version, int page, int size, String sortField, String sortDirection) {
        return LIST_KEY_PREFIX + version + ":p" + page + ":s" + size + ":sort:" + sortField + ":" + sortDirection;
    }

    String buildDetailKey(long version, UUID productId) {
        return DETAIL_KEY_PREFIX + version + ":" + productId;
    }

    private OptionalLong readVersion(String versionKey) {
        try {
            String raw = redisTemplate.opsForValue().get(versionKey);
            if (raw == null || raw.isBlank()) {
                return OptionalLong.of(0L);
            }
            return OptionalLong.of(Long.parseLong(raw.trim()));
        } catch (RuntimeException ex) {
            metrics.recordRedisFallback("catalog_cache", "version_read");
            log.warn("Redis cache version read failed for key {}; bypassing cache: {}", versionKey, ex.getMessage());
            return OptionalLong.empty();
        }
    }

    private <T> Optional<T> readJson(String cacheType, String key, Class<T> type) {
        try {
            String raw = redisTemplate.opsForValue().get(key);
            if (raw == null) {
                metrics.recordCatalogCache(cacheType, "miss");
                return Optional.empty();
            }
            T value = objectMapper.readValue(raw, type);
            metrics.recordCatalogCache(cacheType, "hit");
            return Optional.of(value);
        } catch (Exception ex) {
            metrics.recordRedisFallback("catalog_cache", "get");
            log.warn("Redis catalog cache read failed for key {}; falling back to DB: {}", key, ex.getMessage());
            return Optional.empty();
        }
    }

    private void writeJson(String key, Object value) {
        try {
            String json = objectMapper.writeValueAsString(value);
            redisTemplate.opsForValue().set(key, json, Duration.ofSeconds(properties.ttlSeconds()));
        } catch (Exception ex) {
            metrics.recordRedisFallback("catalog_cache", "put");
            log.warn("Redis catalog cache write failed for key {}: {}", key, ex.getMessage());
        }
    }
}

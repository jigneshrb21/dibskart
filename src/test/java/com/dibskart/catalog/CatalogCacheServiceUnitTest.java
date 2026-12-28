package com.dibskart.catalog;

import com.dibskart.metrics.DibskartMetrics;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.lettuce.core.RedisException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class CatalogCacheServiceUnitTest {

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private ValueOperations<String, String> valueOperations;

    @Mock
    private DibskartMetrics metrics;

    private CatalogCacheService service;

    @BeforeEach
    void setUp() {
        ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
        service = new CatalogCacheService(
                redisTemplate,
                objectMapper,
                new CatalogCacheProperties(true, 60, 9),
                metrics
        );
    }

    @Test
    void missingVersionMeansZeroAndFirstEvictionIncrementsBothKeys() {
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(CatalogCacheService.LIST_VERSION_KEY)).thenReturn(null);
        UUID productId = UUID.randomUUID();
        when(valueOperations.get(CatalogCacheService.DETAIL_VERSION_PREFIX + productId)).thenReturn(null);

        assertThat(service.readListVersion()).isEqualTo(OptionalLong.of(0L));
        assertThat(service.readDetailVersion(productId)).isEqualTo(OptionalLong.of(0L));

        service.evictAfterCommit(productId);

        verify(valueOperations).increment(CatalogCacheService.DETAIL_VERSION_PREFIX + productId);
        verify(valueOperations).increment(CatalogCacheService.LIST_VERSION_KEY);
    }

    @Test
    void normalizedListKeysAndBoundedCacheabilityRules() {
        assertThat(service.buildListKey(0L, 0, 20, "createdAt", "desc"))
                .isEqualTo("dibskart:cache:products:list:v0:p0:s20:sort:createdAt:desc");

        assertThat(service.isListCacheable(null, null, null, 0)).isTrue();
        assertThat(service.isListCacheable(null, null, null, 9)).isTrue();
        assertThat(service.isListCacheable("%phone%", null, null, 0)).isFalse();
        assertThat(service.isListCacheable(null, 100L, null, 0)).isFalse();
        assertThat(service.isListCacheable(null, null, 500L, 0)).isFalse();
        assertThat(service.isListCacheable(null, null, null, 10)).isFalse();
    }

    @Test
    void catchesEveryRedisRuntimeFailureOnReadWriteAndEvictWithoutThrowing() {
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.get(anyString())).thenThrow(new RedisException("Connection closed / rejected"));
        doThrow(new IllegalStateException("Disconnected client rejected command"))
                .when(valueOperations).set(anyString(), anyString(), any());
        when(valueOperations.increment(anyString()))
                .thenThrow(new RedisException("Command rejected while disconnected"));

        UUID productId = UUID.randomUUID();
        assertThat(service.readListVersion()).isEmpty();
        assertThat(service.readDetailVersion(productId)).isEmpty();
        assertThat(service.getListPage(0L, 0, 20, "createdAt", "desc")).isEqualTo(Optional.empty());
        assertThat(service.getDetail(0L, productId)).isEqualTo(Optional.empty());

        CatalogProductResponse detail = new CatalogProductResponse(
                productId, "SKU", "Name", "Desc", 1000L, "USD", true, Instant.now(), Instant.now()
        );
        service.putDetail(0L, productId, detail);
        service.putListPage(0L, 0, 20, "createdAt", "desc",
                new ProductPageResponse(List.of(detail), 0, 20, 1, 1, false, false));
        service.evictAfterCommit(productId);
    }
}

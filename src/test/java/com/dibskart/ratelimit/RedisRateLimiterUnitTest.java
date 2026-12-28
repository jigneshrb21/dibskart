package com.dibskart.ratelimit;

import com.dibskart.common.error.RateLimitExceededException;
import com.dibskart.metrics.DibskartMetrics;
import io.lettuce.core.RedisException;
import jakarta.servlet.http.HttpServletRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class RedisRateLimiterUnitTest {

    @Mock
    private StringRedisTemplate redisTemplate;

    @Mock
    private DibskartMetrics metrics;

    private RateLimitProperties defaultProps;
    private RateLimiterService service;

    @BeforeEach
    void setUp() {
        defaultProps = new RateLimitProperties(
                true,
                false,
                new RateLimitProperties.LimitRule(5, 60),
                new RateLimitProperties.LimitRule(10, 60),
                new RateLimitProperties.LimitRule(5, 60),
                new RateLimitProperties.LimitRule(10, 60)
        );
        service = new RateLimiterService(redisTemplate, defaultProps, metrics);
    }

    @Test
    void xForwardedForIsIgnoredUnlessExplicitlyTrusted() {
        HttpServletRequest request = mock(HttpServletRequest.class);
        when(request.getRemoteAddr()).thenReturn("198.51.100.10");

        ClientIpResolver untrusted = new ClientIpResolver(defaultProps);
        assertThat(untrusted.resolve(request)).isEqualTo("198.51.100.10");

        RateLimitProperties trustedProps = new RateLimitProperties(
                true,
                true,
                defaultProps.register(),
                defaultProps.loginIp(),
                defaultProps.loginEmail(),
                defaultProps.checkout()
        );
        when(request.getHeader("X-Forwarded-For")).thenReturn("203.0.113.5, 10.0.0.1");
        ClientIpResolver trusted = new ClientIpResolver(trustedProps);
        assertThat(trusted.resolve(request)).isEqualTo("203.0.113.5");
    }

    @Test
    void deniedLoginThrows429WithCeilingRetryAfterSeconds() {
        when(redisTemplate.execute(any(), anyList(), any(), any(), any(), any()))
                .thenReturn(List.of(0L, 45_001L));

        assertThatThrownBy(() -> service.checkLogin("127.0.0.1", "Alice@Example.com"))
                .isInstanceOf(RateLimitExceededException.class)
                .satisfies(ex -> {
                    RateLimitExceededException rle = (RateLimitExceededException) ex;
                    assertThat(rle.getStatus().value()).isEqualTo(429);
                    assertThat(rle.getCode()).isEqualTo("RATE_LIMIT_EXCEEDED");
                    assertThat(rle.getRetryAfterSeconds()).isEqualTo(46L);
                });
    }

    @Test
    void catchesAnyRedisRuntimeExceptionIncludingRejectedCommandsAndAllowsRequest() {
        doThrow(new RedisException("Rejected command while disconnected"))
                .when(redisTemplate)
                .execute(any(), anyList(), any(), any());
        service.checkRegister("127.0.0.1");

        doThrow(new IllegalStateException("Lettuce command rejected"))
                .when(redisTemplate)
                .execute(any(), anyList(), any(), any());
        service.checkCheckout(UUID.randomUUID());
    }
}

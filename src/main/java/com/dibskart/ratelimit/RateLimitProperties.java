package com.dibskart.ratelimit;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "dibskart.rate-limit")
public record RateLimitProperties(
        boolean enabled,
        boolean trustForwardedFor,
        LimitRule register,
        LimitRule loginIp,
        LimitRule loginEmail,
        LimitRule checkout
) {
    public record LimitRule(int maxRequests, long windowSeconds) {
    }
}

package com.dibskart.metrics;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "dibskart.metrics")
public record MetricsProperties(
        boolean schedulersEnabled,
        long outboxPollIntervalMs,
        long kafkaLagPollIntervalMs
) {
}

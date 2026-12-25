package com.dibskart.outbox;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "dibskart.outbox")
public record OutboxProperties(
        boolean schedulerEnabled,
        long pollIntervalMs,
        int batchSize,
        int leaseSeconds,
        long sendTimeoutMs,
        long retryInitialBackoffMs,
        long retryMaxBackoffMs
) {
}

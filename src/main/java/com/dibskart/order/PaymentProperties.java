package com.dibskart.order;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "dibskart.payment")
public record PaymentProperties(
        long timeoutMs,
        boolean expirySchedulerEnabled,
        long expiryPollIntervalMs,
        int expiryBatchSize,
        boolean recoverySchedulerEnabled,
        long recoveryPollIntervalMs,
        long processingRecoveryAgeMs,
        int recoveryBatchSize
) {
}

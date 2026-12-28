package com.dibskart.outbox;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "dibskart.kafka")
public record KafkaTopicProperties(
        Topics topics,
        Consumer consumer
) {
    public record Topics(
            String orderEvents,
            String orderEventsDlt,
            String paymentRequests,
            String paymentRequestsDlt,
            String paymentResults,
            String paymentResultsDlt,
            String notifications,
            String notificationsDlt,
            int partitions,
            int replicas
    ) {
    }

    public record Consumer(
            String paymentGroupId,
            String orderSagaGroupId,
            String notificationGroupId,
            Retry retry
    ) {
        public record Retry(
                long initialIntervalMs,
                double multiplier,
                long maxIntervalMs,
                int maxRetries
        ) {
        }
    }
}

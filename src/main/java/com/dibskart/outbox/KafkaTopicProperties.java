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
            int partitions,
            int replicas
    ) {
    }

    public record Consumer(Retry retry) {
        public record Retry(
                long initialIntervalMs,
                double multiplier,
                long maxIntervalMs,
                int maxRetries
        ) {
        }
    }
}

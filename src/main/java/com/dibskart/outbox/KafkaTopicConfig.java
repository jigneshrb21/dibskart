package com.dibskart.outbox;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
class KafkaTopicConfig {

    @Bean
    NewTopic orderEventsTopic(KafkaTopicProperties properties) {
        var topics = properties.topics();
        return TopicBuilder.name(topics.orderEvents())
                .partitions(topics.partitions())
                .replicas(topics.replicas())
                .build();
    }

    @Bean
    NewTopic orderEventsDltTopic(KafkaTopicProperties properties) {
        var topics = properties.topics();
        return TopicBuilder.name(topics.orderEventsDlt())
                .partitions(topics.partitions())
                .replicas(topics.replicas())
                .build();
    }
}

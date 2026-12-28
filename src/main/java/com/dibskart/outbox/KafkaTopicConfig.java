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

    @Bean
    NewTopic paymentRequestsTopic(KafkaTopicProperties properties) {
        var topics = properties.topics();
        return TopicBuilder.name(topics.paymentRequests())
                .partitions(topics.partitions())
                .replicas(topics.replicas())
                .build();
    }

    @Bean
    NewTopic paymentRequestsDltTopic(KafkaTopicProperties properties) {
        var topics = properties.topics();
        return TopicBuilder.name(topics.paymentRequestsDlt())
                .partitions(topics.partitions())
                .replicas(topics.replicas())
                .build();
    }

    @Bean
    NewTopic paymentResultsTopic(KafkaTopicProperties properties) {
        var topics = properties.topics();
        return TopicBuilder.name(topics.paymentResults())
                .partitions(topics.partitions())
                .replicas(topics.replicas())
                .build();
    }

    @Bean
    NewTopic paymentResultsDltTopic(KafkaTopicProperties properties) {
        var topics = properties.topics();
        return TopicBuilder.name(topics.paymentResultsDlt())
                .partitions(topics.partitions())
                .replicas(topics.replicas())
                .build();
    }

    @Bean
    NewTopic notificationsTopic(KafkaTopicProperties properties) {
        var topics = properties.topics();
        return TopicBuilder.name(topics.notifications())
                .partitions(topics.partitions())
                .replicas(topics.replicas())
                .build();
    }

    @Bean
    NewTopic notificationsDltTopic(KafkaTopicProperties properties) {
        var topics = properties.topics();
        return TopicBuilder.name(topics.notificationsDlt())
                .partitions(topics.partitions())
                .replicas(topics.replicas())
                .build();
    }
}

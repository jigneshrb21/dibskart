package com.dibskart.activity;

import com.dibskart.outbox.KafkaTopicProperties;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaOperations;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.kafka.support.serializer.DeserializationException;

@Configuration
class KafkaConsumerConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerConfig.class);

    @Bean
    CommonErrorHandler kafkaErrorHandler(
            KafkaOperations<?, ?> kafkaOperations,
            KafkaTopicProperties topicProperties
    ) {
        var topics = topicProperties.topics();
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                kafkaOperations,
                (record, ex) -> {
                    String dltTopic;
                    if (topics.orderEvents().equals(record.topic())) {
                        dltTopic = topics.orderEventsDlt();
                    } else if (topics.paymentRequests().equals(record.topic())) {
                        dltTopic = topics.paymentRequestsDlt();
                    } else if (topics.paymentResults().equals(record.topic())) {
                        dltTopic = topics.paymentResultsDlt();
                    } else if (topics.notifications().equals(record.topic())) {
                        dltTopic = topics.notificationsDlt();
                    } else {
                        dltTopic = record.topic() + ".DLT";
                    }
                    return new TopicPartition(dltTopic, record.partition());
                }
        );

        var retryConfig = topicProperties.consumer().retry();
        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(retryConfig.maxRetries());
        backOff.setInitialInterval(retryConfig.initialIntervalMs());
        backOff.setMultiplier(retryConfig.multiplier());
        backOff.setMaxInterval(retryConfig.maxIntervalMs());

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, backOff);
        errorHandler.addNotRetryableExceptions(
                NonRetryableMessageException.class,
                DeserializationException.class
        );
        errorHandler.setCommitRecovered(true);
        errorHandler.setRetryListeners((record, ex, deliveryAttempt) ->
                log.warn("Retrying record from topic={} partition={} offset={} attempt={} due to {}",
                        record.topic(), record.partition(), record.offset(), deliveryAttempt, ex.getMessage())
        );
        return errorHandler;
    }
}

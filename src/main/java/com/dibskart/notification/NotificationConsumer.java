package com.dibskart.notification;

import com.dibskart.activity.NonRetryableMessageException;
import com.dibskart.common.event.OrderNotificationEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
class NotificationConsumer {

    private final ObjectMapper objectMapper;
    private final NotificationService notificationService;

    NotificationConsumer(ObjectMapper objectMapper, NotificationService notificationService) {
        this.objectMapper = objectMapper;
        this.notificationService = notificationService;
    }

    @KafkaListener(
            topics = "${dibskart.kafka.topics.notifications}",
            groupId = "${dibskart.kafka.consumer.notification-group-id}"
    )
    void onMessage(ConsumerRecord<String, String> record) {
        if (record.value() == null || record.value().isBlank()) {
            throw new NonRetryableMessageException("Received empty notification message");
        }

        OrderNotificationEvent event;
        try {
            event = objectMapper.readValue(record.value(), OrderNotificationEvent.class);
        } catch (JsonProcessingException ex) {
            throw new NonRetryableMessageException("Malformed OrderNotificationEvent JSON", ex);
        }

        notificationService.handleOrderNotificationEvent(event);
    }
}

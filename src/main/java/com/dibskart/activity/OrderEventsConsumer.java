package com.dibskart.activity;

import com.dibskart.common.event.OrderConfirmedEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
class OrderEventsConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderEventsConsumer.class);

    private final ObjectMapper objectMapper;
    private final OrderActivityService orderActivityService;

    OrderEventsConsumer(ObjectMapper objectMapper, OrderActivityService orderActivityService) {
        this.objectMapper = objectMapper;
        this.orderActivityService = orderActivityService;
    }

    @KafkaListener(
            topics = "${dibskart.kafka.topics.order-events}",
            groupId = "${spring.kafka.consumer.group-id}"
    )
    void onMessage(ConsumerRecord<String, String> record) {
        if (record.value() == null || record.value().isBlank()) {
            throw new NonRetryableMessageException("Received empty order event message");
        }

        OrderConfirmedEvent event;
        try {
            event = objectMapper.readValue(record.value(), OrderConfirmedEvent.class);
        } catch (JsonProcessingException ex) {
            throw new NonRetryableMessageException("Malformed OrderConfirmedEvent JSON", ex);
        }

        if (event.eventId() == null
                || event.aggregateId() == null
                || event.occurredAt() == null
                || event.eventType() == null
                || !OrderConfirmedEvent.EVENT_TYPE.equals(event.eventType())) {
            throw new NonRetryableMessageException("Invalid OrderConfirmedEvent envelope: " + event.eventType());
        }

        boolean recorded = orderActivityService.recordActivity(event);
        if (!recorded) {
            log.debug("Ignored duplicate order event {}", event.eventId());
        }
    }
}

package com.dibskart.order;

import com.dibskart.activity.NonRetryableMessageException;
import com.dibskart.common.event.PaymentFailedEvent;
import com.dibskart.common.event.PaymentSucceededEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderPaymentResultsConsumer {

    private final ObjectMapper objectMapper;
    private final OrderSagaService orderSagaService;

    OrderPaymentResultsConsumer(ObjectMapper objectMapper, OrderSagaService orderSagaService) {
        this.objectMapper = objectMapper;
        this.orderSagaService = orderSagaService;
    }

    @KafkaListener(
            topics = "${dibskart.kafka.topics.payment-results}",
            groupId = "${dibskart.kafka.consumer.order-saga-group-id}"
    )
    public void onMessage(ConsumerRecord<String, String> record) {
        if (record.value() == null || record.value().isBlank()) {
            throw new NonRetryableMessageException("Received empty payment result message");
        }

        JsonNode tree;
        try {
            tree = objectMapper.readTree(record.value());
        } catch (JsonProcessingException ex) {
            throw new NonRetryableMessageException("Malformed payment result JSON", ex);
        }

        String eventType = tree.path("eventType").asText("");
        if (PaymentSucceededEvent.EVENT_TYPE.equals(eventType)) {
            PaymentSucceededEvent event = deserialize(tree, PaymentSucceededEvent.class, eventType);
            validateEnvelope(event.eventId(), event.aggregateId(), event.occurredAt(), eventType);
            orderSagaService.handlePaymentSucceeded(event);
        } else if (PaymentFailedEvent.EVENT_TYPE.equals(eventType)) {
            PaymentFailedEvent event = deserialize(tree, PaymentFailedEvent.class, eventType);
            validateEnvelope(event.eventId(), event.aggregateId(), event.occurredAt(), eventType);
            orderSagaService.handlePaymentFailed(event);
        } else {
            throw new NonRetryableMessageException("Unsupported payment result eventType: " + eventType);
        }
    }

    private <T> T deserialize(JsonNode tree, Class<T> targetClass, String eventType) {
        try {
            return objectMapper.treeToValue(tree, targetClass);
        } catch (JsonProcessingException ex) {
            throw new NonRetryableMessageException("Invalid " + eventType + " JSON structure", ex);
        }
    }

    private void validateEnvelope(Object eventId, Object aggregateId, Object occurredAt, String eventType) {
        if (eventId == null || aggregateId == null || occurredAt == null) {
            throw new NonRetryableMessageException("Invalid " + eventType + " envelope");
        }
    }
}

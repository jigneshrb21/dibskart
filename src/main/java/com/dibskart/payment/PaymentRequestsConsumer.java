package com.dibskart.payment;

import com.dibskart.activity.NonRetryableMessageException;
import com.dibskart.common.event.PaymentRefundRequestedEvent;
import com.dibskart.common.event.PaymentRequestedEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
class PaymentRequestsConsumer {

    private final ObjectMapper objectMapper;
    private final PaymentService paymentService;

    PaymentRequestsConsumer(ObjectMapper objectMapper, PaymentService paymentService) {
        this.objectMapper = objectMapper;
        this.paymentService = paymentService;
    }

    @KafkaListener(
            topics = "${dibskart.kafka.topics.payment-requests}",
            groupId = "${dibskart.kafka.consumer.payment-group-id}"
    )
    void onMessage(ConsumerRecord<String, String> record) {
        if (record.value() == null || record.value().isBlank()) {
            throw new NonRetryableMessageException("Received empty payment request message");
        }

        JsonNode tree;
        try {
            tree = objectMapper.readTree(record.value());
        } catch (JsonProcessingException ex) {
            throw new NonRetryableMessageException("Malformed payment request JSON", ex);
        }

        String eventType = tree.path("eventType").asText("");
        if (PaymentRequestedEvent.EVENT_TYPE.equals(eventType)) {
            PaymentRequestedEvent event = deserialize(tree, PaymentRequestedEvent.class, eventType);
            validateEnvelope(event.eventId(), event.aggregateId(), event.occurredAt(), eventType);
            paymentService.handlePaymentRequested(event);
        } else if (PaymentRefundRequestedEvent.EVENT_TYPE.equals(eventType)) {
            PaymentRefundRequestedEvent event = deserialize(tree, PaymentRefundRequestedEvent.class, eventType);
            validateEnvelope(event.eventId(), event.aggregateId(), event.occurredAt(), eventType);
            paymentService.handlePaymentRefundRequested(event);
        } else {
            throw new NonRetryableMessageException("Unsupported payment request eventType: " + eventType);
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

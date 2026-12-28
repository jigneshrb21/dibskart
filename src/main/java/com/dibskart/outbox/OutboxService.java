package com.dibskart.outbox;

import com.dibskart.common.event.OrderConfirmedEvent;
import com.dibskart.common.event.OrderNotificationEvent;
import com.dibskart.common.event.PaymentFailedEvent;
import com.dibskart.common.event.PaymentRefundRequestedEvent;
import com.dibskart.common.event.PaymentRequestedEvent;
import com.dibskart.common.event.PaymentSucceededEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

@Service
public class OutboxService {

    private final OutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;

    OutboxService(OutboxRepository outboxRepository, ObjectMapper objectMapper) {
        this.outboxRepository = outboxRepository;
        this.objectMapper = objectMapper;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public UUID enqueueOrderConfirmed(OrderConfirmedEvent.Payload payload) {
        UUID eventId = UUID.randomUUID();
        OrderConfirmedEvent event = new OrderConfirmedEvent(
                eventId,
                OrderConfirmedEvent.EVENT_TYPE,
                OrderConfirmedEvent.AGGREGATE_TYPE,
                payload.orderId(),
                nowMicros(),
                payload
        );
        return enqueue(eventId, OrderConfirmedEvent.AGGREGATE_TYPE, payload.orderId(), OrderConfirmedEvent.EVENT_TYPE, event);
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public UUID enqueuePaymentRequested(PaymentRequestedEvent.Payload payload) {
        UUID eventId = UUID.randomUUID();
        PaymentRequestedEvent event = new PaymentRequestedEvent(
                eventId,
                PaymentRequestedEvent.EVENT_TYPE,
                PaymentRequestedEvent.AGGREGATE_TYPE,
                payload.orderId(),
                nowMicros(),
                payload
        );
        return enqueue(eventId, PaymentRequestedEvent.AGGREGATE_TYPE, payload.orderId(), PaymentRequestedEvent.EVENT_TYPE, event);
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public UUID enqueuePaymentSucceeded(PaymentSucceededEvent.Payload payload) {
        UUID eventId = UUID.randomUUID();
        PaymentSucceededEvent event = new PaymentSucceededEvent(
                eventId,
                PaymentSucceededEvent.EVENT_TYPE,
                PaymentSucceededEvent.AGGREGATE_TYPE,
                payload.orderId(),
                nowMicros(),
                payload
        );
        return enqueue(eventId, PaymentSucceededEvent.AGGREGATE_TYPE, payload.orderId(), PaymentSucceededEvent.EVENT_TYPE, event);
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public UUID enqueuePaymentFailed(PaymentFailedEvent.Payload payload) {
        UUID eventId = UUID.randomUUID();
        PaymentFailedEvent event = new PaymentFailedEvent(
                eventId,
                PaymentFailedEvent.EVENT_TYPE,
                PaymentFailedEvent.AGGREGATE_TYPE,
                payload.orderId(),
                nowMicros(),
                payload
        );
        return enqueue(eventId, PaymentFailedEvent.AGGREGATE_TYPE, payload.orderId(), PaymentFailedEvent.EVENT_TYPE, event);
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public UUID enqueuePaymentRefundRequested(PaymentRefundRequestedEvent.Payload payload) {
        UUID eventId = UUID.randomUUID();
        PaymentRefundRequestedEvent event = new PaymentRefundRequestedEvent(
                eventId,
                PaymentRefundRequestedEvent.EVENT_TYPE,
                PaymentRefundRequestedEvent.AGGREGATE_TYPE,
                payload.orderId(),
                nowMicros(),
                payload
        );
        return enqueue(
                eventId,
                PaymentRefundRequestedEvent.AGGREGATE_TYPE,
                payload.orderId(),
                PaymentRefundRequestedEvent.EVENT_TYPE,
                event
        );
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public UUID enqueueOrderNotification(OrderNotificationEvent.Payload payload) {
        UUID eventId = UUID.randomUUID();
        OrderNotificationEvent event = new OrderNotificationEvent(
                eventId,
                OrderNotificationEvent.EVENT_TYPE,
                OrderNotificationEvent.AGGREGATE_TYPE,
                payload.orderId(),
                nowMicros(),
                payload
        );
        return enqueue(
                eventId,
                OrderNotificationEvent.AGGREGATE_TYPE,
                payload.orderId(),
                OrderNotificationEvent.EVENT_TYPE,
                event
        );
    }

    private UUID enqueue(UUID eventId, String aggregateType, UUID aggregateId, String eventType, Object event) {
        String serializedPayload;
        try {
            serializedPayload = objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize " + eventType + " for aggregate " + aggregateId, ex);
        }

        outboxRepository.insertPending(
                eventId,
                aggregateType,
                aggregateId,
                eventType,
                serializedPayload
        );
        return eventId;
    }

    private Instant nowMicros() {
        return Instant.now().truncatedTo(ChronoUnit.MICROS);
    }
}

package com.dibskart.outbox;

import com.dibskart.common.event.OrderConfirmedEvent;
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
                Instant.now().truncatedTo(ChronoUnit.MICROS),
                payload
        );

        String serializedPayload;
        try {
            serializedPayload = objectMapper.writeValueAsString(event);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException("Failed to serialize OrderConfirmedEvent for order " + payload.orderId(), ex);
        }

        OutboxEventEntity entity = new OutboxEventEntity(
                eventId,
                OrderConfirmedEvent.AGGREGATE_TYPE,
                payload.orderId(),
                OrderConfirmedEvent.EVENT_TYPE,
                serializedPayload
        );
        outboxRepository.saveAndFlush(entity);
        return eventId;
    }
}

package com.dibskart.activity;

import com.dibskart.common.event.OrderConfirmedEvent;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
public class OrderActivityService {

    private final OrderActivityRepository orderActivityRepository;

    OrderActivityService(OrderActivityRepository orderActivityRepository) {
        this.orderActivityRepository = orderActivityRepository;
    }

    @Transactional
    public boolean recordActivity(OrderConfirmedEvent event) {
        var payload = event.payload();
        if (payload == null
                || payload.orderId() == null
                || payload.productId() == null
                || payload.quantity() <= 0
                || payload.totalPriceCents() <= 0
                || payload.currency() == null
                || payload.currency().trim().length() != 3) {
            throw new NonRetryableMessageException("Invalid OrderConfirmed payload for event " + event.eventId());
        }

        int inserted = orderActivityRepository.insertIfAbsent(
                UUID.randomUUID(),
                event.eventId(),
                payload.orderId(),
                payload.productId(),
                event.eventType(),
                payload.quantity(),
                payload.totalPriceCents(),
                payload.currency().trim().toUpperCase(java.util.Locale.ROOT),
                event.occurredAt()
        );
        return inserted == 1;
    }
}

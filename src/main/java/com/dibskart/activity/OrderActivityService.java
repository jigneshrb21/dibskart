package com.dibskart.activity;

import com.dibskart.common.event.OrderConfirmedEvent;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Locale;
import java.util.UUID;

@Service
public class OrderActivityService {

    private final OrderActivityRepository orderActivityRepository;
    private final OrderActivityItemRepository orderActivityItemRepository;

    OrderActivityService(
            OrderActivityRepository orderActivityRepository,
            OrderActivityItemRepository orderActivityItemRepository
    ) {
        this.orderActivityRepository = orderActivityRepository;
        this.orderActivityItemRepository = orderActivityItemRepository;
    }

    @Transactional
    public boolean recordActivity(OrderConfirmedEvent event) {
        var payload = event.payload();
        if (payload == null
                || payload.orderId() == null
                || payload.quantity() <= 0
                || payload.totalPriceCents() <= 0
                || payload.currency() == null
                || payload.currency().trim().length() != 3) {
            throw new NonRetryableMessageException("Invalid OrderConfirmed payload for event " + event.eventId());
        }

        List<OrderConfirmedEvent.Payload.Item> items = resolveAndValidateItems(event.eventId(), payload);
        String normalizedCurrency = payload.currency().trim().toUpperCase(Locale.ROOT);
        UUID activityId = UUID.randomUUID();
        UUID headerProductId = payload.productId();
        if (headerProductId == null && items.size() == 1) {
            headerProductId = items.get(0).productId();
        }

        int inserted = orderActivityRepository.insertIfAbsent(
                activityId,
                event.eventId(),
                payload.orderId(),
                headerProductId,
                event.eventType(),
                payload.quantity(),
                payload.totalPriceCents(),
                normalizedCurrency,
                event.occurredAt()
        );
        if (inserted != 1) {
            return false;
        }

        for (OrderConfirmedEvent.Payload.Item item : items) {
            orderActivityItemRepository.insertIfAbsent(
                    UUID.randomUUID(),
                    activityId,
                    payload.orderId(),
                    item.productId(),
                    item.quantity(),
                    item.unitPriceCents(),
                    item.lineTotalCents(),
                    normalizedCurrency,
                    event.occurredAt()
            );
        }
        return true;
    }

    private List<OrderConfirmedEvent.Payload.Item> resolveAndValidateItems(
            UUID eventId,
            OrderConfirmedEvent.Payload payload
    ) {
        if (payload.items() != null && !payload.items().isEmpty()) {
            for (OrderConfirmedEvent.Payload.Item item : payload.items()) {
                if (item == null
                        || item.productId() == null
                        || item.quantity() <= 0
                        || item.unitPriceCents() <= 0
                        || item.lineTotalCents() <= 0) {
                    throw new NonRetryableMessageException(
                            "Invalid OrderConfirmed item payload for event " + eventId
                    );
                }
            }
            return payload.items();
        }

        // Legacy single-item OrderConfirmedEvent without items list
        if (payload.productId() == null || payload.unitPriceCents() == null || payload.unitPriceCents() <= 0) {
            throw new NonRetryableMessageException("Invalid OrderConfirmed payload for event " + eventId);
        }
        return List.of(new OrderConfirmedEvent.Payload.Item(
                payload.productId(),
                payload.quantity(),
                payload.unitPriceCents(),
                payload.totalPriceCents()
        ));
    }
}

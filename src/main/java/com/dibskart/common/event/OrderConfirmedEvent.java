package com.dibskart.common.event;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record OrderConfirmedEvent(
        UUID eventId,
        String eventType,
        String aggregateType,
        UUID aggregateId,
        Instant occurredAt,
        Payload payload
) {
    public static final String EVENT_TYPE = "OrderConfirmed";
    public static final String AGGREGATE_TYPE = "Order";

    public record Payload(
            UUID orderId,
            UUID productId,
            int quantity,
            Long unitPriceCents,
            long totalPriceCents,
            String currency,
            String status,
            List<Item> items
    ) {
        public Payload(
                UUID orderId,
                UUID productId,
                int quantity,
                Long unitPriceCents,
                long totalPriceCents,
                String currency,
                String status
        ) {
            this(orderId, productId, quantity, unitPriceCents, totalPriceCents, currency, status, null);
        }

        public record Item(
                UUID productId,
                int quantity,
                long unitPriceCents,
                long lineTotalCents
        ) {
        }
    }
}

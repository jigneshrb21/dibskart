package com.dibskart.common.event;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public record PaymentRequestedEvent(
        UUID eventId,
        String eventType,
        String aggregateType,
        UUID aggregateId,
        Instant occurredAt,
        Payload payload
) {
    public static final String EVENT_TYPE = "PaymentRequested";
    public static final String AGGREGATE_TYPE = "Order";

    public record Payload(
            UUID orderId,
            UUID productId,
            int quantity,
            long amountCents,
            String currency,
            Instant paymentDeadlineAt,
            List<Item> items
    ) {
        public Payload(
                UUID orderId,
                UUID productId,
                int quantity,
                long amountCents,
                String currency,
                Instant paymentDeadlineAt
        ) {
            this(orderId, productId, quantity, amountCents, currency, paymentDeadlineAt, null);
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

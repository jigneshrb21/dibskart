package com.dibskart.common.event;

import java.time.Instant;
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
            Instant paymentDeadlineAt
    ) {
    }
}

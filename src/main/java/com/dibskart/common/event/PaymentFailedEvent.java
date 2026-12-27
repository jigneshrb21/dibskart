package com.dibskart.common.event;

import java.time.Instant;
import java.util.UUID;

public record PaymentFailedEvent(
        UUID eventId,
        String eventType,
        String aggregateType,
        UUID aggregateId,
        Instant occurredAt,
        Payload payload
) {
    public static final String EVENT_TYPE = "PaymentFailed";
    public static final String AGGREGATE_TYPE = "Order";

    public record Payload(
            UUID paymentId,
            UUID orderId,
            long amountCents,
            String currency,
            String reason
    ) {
    }
}

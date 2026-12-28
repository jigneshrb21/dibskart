package com.dibskart.common.event;

import java.time.Instant;
import java.util.UUID;

public record OrderNotificationEvent(
        UUID eventId,
        String eventType,
        String aggregateType,
        UUID aggregateId,
        Instant occurredAt,
        Payload payload
) {
    public static final String EVENT_TYPE = "OrderNotificationRequested";
    public static final String AGGREGATE_TYPE = "Order";

    public record Payload(
            UUID orderId,
            UUID userId,
            String notificationType,
            long amountCents,
            String currency,
            String reason
    ) {
    }
}

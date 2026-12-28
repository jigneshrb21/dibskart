package com.dibskart.notification;

import java.time.Instant;
import java.util.UUID;

public record NotificationResponse(
        UUID id,
        UUID orderId,
        NotificationType type,
        String title,
        String message,
        boolean read,
        Instant readAt,
        Instant deliveredAt,
        Instant occurredAt,
        Instant createdAt
) {
}

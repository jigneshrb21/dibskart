package com.dibskart.notification;

import java.time.Instant;
import java.util.UUID;

/**
 * Simulated external notification channel executed outside a database transaction.
 *
 * <p>Delivery is at-least-once: if the consumer or host crashes after {@link #send(NotificationMessage)}
 * succeeds but before {@code delivered_at} is persisted, a subsequent redelivery observes
 * {@code delivered_at IS NULL} and invokes {@link #send(NotificationMessage)} again with the same
 * {@code eventId}. Downstream channels can deduplicate using {@code eventId}.
 */
public interface NotificationSender {

    void send(NotificationMessage message);

    record NotificationMessage(
            UUID eventId,
            UUID notificationId,
            UUID orderId,
            UUID userId,
            NotificationType type,
            String title,
            String message,
            Instant occurredAt
    ) {
    }
}

package com.dibskart.notification;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "notifications")
class NotificationEntity {

    @Id
    @Column(name = "id", nullable = false, updatable = false)
    private UUID id;

    @Column(name = "event_id", nullable = false, updatable = false, unique = true)
    private UUID eventId;

    @Column(name = "user_id", nullable = false, updatable = false)
    private UUID userId;

    @Column(name = "order_id", nullable = false, updatable = false)
    private UUID orderId;

    @Enumerated(EnumType.STRING)
    @Column(name = "type", nullable = false, updatable = false, length = 32)
    private NotificationType type;

    @Column(name = "title", nullable = false, updatable = false, length = 160)
    private String title;

    @Column(name = "message", nullable = false, updatable = false, length = 500)
    private String message;

    @Column(name = "is_read", nullable = false)
    private boolean read;

    @Column(name = "read_at")
    private Instant readAt;

    @Column(name = "delivered_at")
    private Instant deliveredAt;

    @Column(name = "occurred_at", nullable = false, updatable = false)
    private Instant occurredAt;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    protected NotificationEntity() {
    }

    UUID getId() {
        return id;
    }

    UUID getEventId() {
        return eventId;
    }

    UUID getUserId() {
        return userId;
    }

    UUID getOrderId() {
        return orderId;
    }

    NotificationType getType() {
        return type;
    }

    String getTitle() {
        return title;
    }

    String getMessage() {
        return message;
    }

    boolean isRead() {
        return read;
    }

    Instant getReadAt() {
        return readAt;
    }

    Instant getDeliveredAt() {
        return deliveredAt;
    }

    Instant getOccurredAt() {
        return occurredAt;
    }

    Instant getCreatedAt() {
        return createdAt;
    }
}

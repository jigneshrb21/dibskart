package com.dibskart.notification;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

@Service
public class NotificationTransactionService {

    private final NotificationRepository notificationRepository;

    NotificationTransactionService(NotificationRepository notificationRepository) {
        this.notificationRepository = notificationRepository;
    }

    @Transactional
    public Optional<NotificationSender.NotificationMessage> saveIfAbsentOrPendingDelivery(
            UUID eventId,
            UUID orderId,
            UUID userId,
            NotificationType type,
            String title,
            String message,
            Instant occurredAt
    ) {
        notificationRepository.insertIfAbsent(
                UUID.randomUUID(),
                eventId,
                userId,
                orderId,
                type.name(),
                title,
                message,
                occurredAt
        );

        NotificationEntity entity = notificationRepository.findByEventId(eventId)
                .orElseThrow(() -> new IllegalStateException(
                        "Notification row missing after ON CONFLICT insert for event " + eventId
                ));

        if (entity.getDeliveredAt() != null) {
            return Optional.empty();
        }

        return Optional.of(new NotificationSender.NotificationMessage(
                entity.getEventId(),
                entity.getId(),
                entity.getOrderId(),
                entity.getUserId(),
                entity.getType(),
                entity.getTitle(),
                entity.getMessage(),
                entity.getOccurredAt()
        ));
    }

    @Transactional
    public void markDelivered(UUID eventId) {
        notificationRepository.markDelivered(eventId);
    }

    @Transactional(readOnly = true)
    public NotificationPageResponse listNotifications(UUID userId, int page, int size) {
        Page<NotificationEntity> resultPage = notificationRepository.findByUserIdOrderByCreatedAtDescIdDesc(
                userId,
                PageRequest.of(page, size)
        );
        return new NotificationPageResponse(
                resultPage.getContent().stream().map(this::toResponse).toList(),
                resultPage.getNumber(),
                resultPage.getSize(),
                resultPage.getTotalElements(),
                resultPage.getTotalPages(),
                resultPage.hasNext(),
                resultPage.hasPrevious()
        );
    }

    @Transactional
    public NotificationResponse markAsRead(UUID userId, UUID notificationId) {
        NotificationEntity updated = notificationRepository.markReadByIdAndUserId(notificationId, userId)
                .orElseThrow(() -> new NotificationNotFoundException(notificationId));
        return toResponse(updated);
    }

    private NotificationResponse toResponse(NotificationEntity entity) {
        return new NotificationResponse(
                entity.getId(),
                entity.getOrderId(),
                entity.getType(),
                entity.getTitle(),
                entity.getMessage(),
                entity.isRead(),
                entity.getReadAt(),
                entity.getDeliveredAt(),
                entity.getOccurredAt(),
                entity.getCreatedAt()
        );
    }
}

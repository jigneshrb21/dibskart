package com.dibskart.notification;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

interface NotificationRepository extends JpaRepository<NotificationEntity, UUID> {

    Optional<NotificationEntity> findByEventId(UUID eventId);

    Page<NotificationEntity> findByUserIdOrderByCreatedAtDescIdDesc(UUID userId, Pageable pageable);

    @Modifying
    @Query(nativeQuery = true, value = """
            INSERT INTO notifications (
                id, event_id, user_id, order_id, type, title, message,
                is_read, read_at, delivered_at, occurred_at, created_at
            ) VALUES (
                :id, :eventId, :userId, :orderId, :type, :title, :message,
                FALSE, NULL, NULL, :occurredAt, NOW()
            )
            ON CONFLICT (event_id) DO NOTHING
            """)
    int insertIfAbsent(
            @Param("id") UUID id,
            @Param("eventId") UUID eventId,
            @Param("userId") UUID userId,
            @Param("orderId") UUID orderId,
            @Param("type") String type,
            @Param("title") String title,
            @Param("message") String message,
            @Param("occurredAt") Instant occurredAt
    );

    @Modifying
    @Query(nativeQuery = true, value = """
            UPDATE notifications
            SET delivered_at = COALESCE(delivered_at, NOW())
            WHERE event_id = :eventId
            """)
    int markDelivered(@Param("eventId") UUID eventId);

    @Query(nativeQuery = true, value = """
            UPDATE notifications
            SET is_read = TRUE,
                read_at = COALESCE(read_at, NOW())
            WHERE id = :notificationId
              AND user_id = :userId
            RETURNING *
            """)
    Optional<NotificationEntity> markReadByIdAndUserId(
            @Param("notificationId") UUID notificationId,
            @Param("userId") UUID userId
    );
}

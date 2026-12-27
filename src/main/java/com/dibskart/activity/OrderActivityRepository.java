package com.dibskart.activity;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.UUID;

interface OrderActivityRepository extends JpaRepository<OrderActivityEntity, UUID> {

    @Modifying(flushAutomatically = true)
    @Query(nativeQuery = true, value = """
            INSERT INTO order_activity (
                id, event_id, order_id, product_id, event_type,
                quantity, total_cents, currency, occurred_at, recorded_at
            ) VALUES (
                :id, :eventId, :orderId, CAST(:productId AS UUID), :eventType,
                :quantity, :totalCents, :currency, :occurredAt, NOW()
            )
            ON CONFLICT (event_id) DO NOTHING
            """)
    int insertIfAbsent(
            @Param("id") UUID id,
            @Param("eventId") UUID eventId,
            @Param("orderId") UUID orderId,
            @Param("productId") UUID productId,
            @Param("eventType") String eventType,
            @Param("quantity") int quantity,
            @Param("totalCents") long totalCents,
            @Param("currency") String currency,
            @Param("occurredAt") Instant occurredAt
    );
}

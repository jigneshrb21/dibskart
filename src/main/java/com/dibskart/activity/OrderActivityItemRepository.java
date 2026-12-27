package com.dibskart.activity;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.UUID;

interface OrderActivityItemRepository extends JpaRepository<OrderActivityItemEntity, UUID> {

    @Modifying(flushAutomatically = true)
    @Query(nativeQuery = true, value = """
            INSERT INTO order_activity_items (
                id, activity_id, order_id, product_id, quantity,
                unit_price_cents, line_total_cents, currency, occurred_at
            ) VALUES (
                :id, :activityId, :orderId, :productId, :quantity,
                :unitPriceCents, :lineTotalCents, :currency, :occurredAt
            )
            ON CONFLICT (activity_id, product_id) DO NOTHING
            """)
    int insertIfAbsent(
            @Param("id") UUID id,
            @Param("activityId") UUID activityId,
            @Param("orderId") UUID orderId,
            @Param("productId") UUID productId,
            @Param("quantity") int quantity,
            @Param("unitPriceCents") long unitPriceCents,
            @Param("lineTotalCents") long lineTotalCents,
            @Param("currency") String currency,
            @Param("occurredAt") Instant occurredAt
    );
}

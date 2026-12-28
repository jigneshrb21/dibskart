package com.dibskart.order;

import org.springframework.data.domain.Page;
import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

interface OrderRepository extends JpaRepository<OrderEntity, UUID> {

    Optional<OrderEntity> findByUserIdAndIdempotencyKey(UUID userId, String idempotencyKey);

    Optional<OrderEntity> findByIdAndUserId(UUID id, UUID userId);

    Page<OrderEntity> findByUserIdOrderByCreatedAtDescIdDesc(UUID userId, Pageable pageable);

    @Query(nativeQuery = true, value = """
            SELECT status AS status,
                   (payment_deadline_at IS NULL OR payment_deadline_at <= NOW()) AS deadlinePassed
            FROM orders
            WHERE id = :orderId
            """)
    Optional<ChargeEligibilityProjection> findChargeEligibility(@Param("orderId") UUID orderId);

    interface ChargeEligibilityProjection {
        String getStatus();

        Boolean getDeadlinePassed();
    }

    @Query(nativeQuery = true, value = """
            INSERT INTO orders (
                id, user_id, total_quantity, total_price_cents,
                currency, status, idempotency_key, request_hash,
                created_at, updated_at, payment_deadline_at
            ) VALUES (
                :id, :userId, :totalQuantity, :totalPriceCents,
                :currency, 'PENDING_PAYMENT', :idempotencyKey, :requestHash,
                NOW(), NOW(), NOW() + (:paymentTimeoutMs * INTERVAL '1 millisecond')
            )
            RETURNING *
            """)
    OrderEntity insertPendingOrder(
            @Param("id") UUID id,
            @Param("userId") UUID userId,
            @Param("totalQuantity") int totalQuantity,
            @Param("totalPriceCents") long totalPriceCents,
            @Param("currency") String currency,
            @Param("idempotencyKey") String idempotencyKey,
            @Param("requestHash") String requestHash,
            @Param("paymentTimeoutMs") long paymentTimeoutMs
    );

    @Query(nativeQuery = true, value = """
            UPDATE orders
            SET status = 'CONFIRMED',
                updated_at = NOW()
            WHERE id = :orderId
              AND status = 'PENDING_PAYMENT'
              AND payment_deadline_at > NOW()
            RETURNING *
            """)
    Optional<OrderEntity> confirmIfPendingBeforeDeadline(@Param("orderId") UUID orderId);

    @Query(nativeQuery = true, value = """
            UPDATE orders
            SET status = 'EXPIRED',
                updated_at = NOW()
            WHERE id = :orderId
              AND status = 'PENDING_PAYMENT'
              AND payment_deadline_at <= NOW()
            RETURNING *
            """)
    Optional<OrderEntity> expireIfPendingPastDeadline(@Param("orderId") UUID orderId);

    @Query(nativeQuery = true, value = """
            UPDATE orders
            SET status = 'CANCELLED',
                updated_at = NOW()
            WHERE id = :orderId
              AND status = 'PENDING_PAYMENT'
            RETURNING *
            """)
    Optional<OrderEntity> cancelIfPending(@Param("orderId") UUID orderId);

    @Query(nativeQuery = true, value = """
            UPDATE orders
            SET status = 'EXPIRED',
                updated_at = NOW()
            WHERE id IN (
                SELECT id
                FROM orders
                WHERE status = 'PENDING_PAYMENT'
                  AND payment_deadline_at <= NOW()
                ORDER BY payment_deadline_at ASC, id ASC
                LIMIT :batchSize
                FOR UPDATE SKIP LOCKED
            )
            AND status = 'PENDING_PAYMENT'
            RETURNING *
            """)
    List<OrderEntity> expireTimedOutBatch(@Param("batchSize") int batchSize);

    @Query(nativeQuery = true, value = "SELECT status FROM orders WHERE id = :orderId")
    Optional<String> findStatusById(@Param("orderId") UUID orderId);

    @Query(nativeQuery = true, value = "SELECT user_id FROM orders WHERE id = :orderId")
    Optional<UUID> findUserIdById(@Param("orderId") UUID orderId);
}

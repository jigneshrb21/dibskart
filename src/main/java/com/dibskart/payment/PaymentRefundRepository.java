package com.dibskart.payment;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

interface PaymentRefundRepository extends JpaRepository<PaymentRefundEntity, UUID> {

    @Modifying(flushAutomatically = true)
    @Query(nativeQuery = true, value = """
            INSERT INTO payment_refunds (
                id, order_id, payment_id, request_event_id, amount_cents, currency,
                status, reason, created_at, updated_at
            ) VALUES (
                :id, :orderId, :paymentId, :requestEventId, :amountCents, :currency,
                'PROCESSING', :reason, NOW(), NOW()
            )
            ON CONFLICT (order_id) DO NOTHING
            """)
    int insertProcessingIfAbsent(
            @Param("id") UUID id,
            @Param("orderId") UUID orderId,
            @Param("paymentId") UUID paymentId,
            @Param("requestEventId") UUID requestEventId,
            @Param("amountCents") long amountCents,
            @Param("currency") String currency,
            @Param("reason") String reason
    );

    Optional<PaymentRefundEntity> findByOrderId(UUID orderId);

    @Query(nativeQuery = true, value = """
            UPDATE payment_refunds
            SET status = 'REFUNDED',
                refund_reference = :refundReference,
                refunded_at = NOW(),
                updated_at = NOW()
            WHERE order_id = :orderId
              AND status = 'PROCESSING'
            RETURNING *
            """)
    Optional<PaymentRefundEntity> markRefunded(
            @Param("orderId") UUID orderId,
            @Param("refundReference") String refundReference
    );

    @Query(nativeQuery = true, value = """
            SELECT *
            FROM payment_refunds
            WHERE status = 'PROCESSING'
              AND updated_at <= NOW() - (:staleAgeMs * INTERVAL '1 millisecond')
            ORDER BY updated_at ASC, id ASC
            LIMIT :batchSize
            """)
    List<PaymentRefundEntity> findStaleProcessing(
            @Param("staleAgeMs") long staleAgeMs,
            @Param("batchSize") int batchSize
    );
}

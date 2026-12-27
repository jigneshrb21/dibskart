package com.dibskart.payment;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

interface PaymentRepository extends JpaRepository<PaymentEntity, UUID> {

    @Modifying(flushAutomatically = true)
    @Query(nativeQuery = true, value = """
            INSERT INTO payments (
                id, order_id, request_event_id, amount_cents, currency,
                status, created_at, updated_at
            ) VALUES (
                :id, :orderId, :requestEventId, :amountCents, :currency,
                'PROCESSING', NOW(), NOW()
            )
            ON CONFLICT (order_id) DO NOTHING
            """)
    int insertProcessingIfAbsent(
            @Param("id") UUID id,
            @Param("orderId") UUID orderId,
            @Param("requestEventId") UUID requestEventId,
            @Param("amountCents") long amountCents,
            @Param("currency") String currency
    );

    Optional<PaymentEntity> findByOrderId(UUID orderId);

    @Query(nativeQuery = true, value = """
            UPDATE payments
            SET status = 'SUCCEEDED',
                gateway_reference = :gatewayReference,
                failure_reason = NULL,
                updated_at = NOW()
            WHERE order_id = :orderId
              AND status = 'PROCESSING'
            RETURNING *
            """)
    Optional<PaymentEntity> markSucceeded(
            @Param("orderId") UUID orderId,
            @Param("gatewayReference") String gatewayReference
    );

    @Query(nativeQuery = true, value = """
            UPDATE payments
            SET status = 'DECLINED',
                failure_reason = :failureReason,
                updated_at = NOW()
            WHERE order_id = :orderId
              AND status = 'PROCESSING'
            RETURNING *
            """)
    Optional<PaymentEntity> markDeclined(
            @Param("orderId") UUID orderId,
            @Param("failureReason") String failureReason
    );

    @Modifying(flushAutomatically = true)
    @Query(nativeQuery = true, value = """
            UPDATE payments
            SET status = 'REFUNDED',
                refund_reference = :refundReference,
                refunded_at = NOW(),
                updated_at = NOW()
            WHERE order_id = :orderId
              AND status = 'SUCCEEDED'
            """)
    int markRefunded(
            @Param("orderId") UUID orderId,
            @Param("refundReference") String refundReference
    );

    @Query(nativeQuery = true, value = """
            SELECT *
            FROM payments
            WHERE status = 'PROCESSING'
              AND updated_at <= NOW() - (:staleAgeMs * INTERVAL '1 millisecond')
            ORDER BY updated_at ASC, id ASC
            LIMIT :batchSize
            """)
    List<PaymentEntity> findStaleProcessing(
            @Param("staleAgeMs") long staleAgeMs,
            @Param("batchSize") int batchSize
    );
}

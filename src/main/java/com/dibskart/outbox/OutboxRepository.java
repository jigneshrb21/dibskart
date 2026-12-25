package com.dibskart.outbox;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

interface OutboxRepository extends JpaRepository<OutboxEventEntity, UUID> {

    @Query(nativeQuery = true, value = """
            UPDATE outbox_events
            SET locked_until = NOW() + (:leaseSeconds * INTERVAL '1 second'),
                locked_by = :instanceId
            WHERE id IN (
                SELECT id
                FROM outbox_events
                WHERE status = 'PENDING'
                  AND next_attempt_at <= NOW()
                  AND (locked_until IS NULL OR locked_until < NOW())
                ORDER BY created_at ASC, id ASC
                LIMIT :batchSize
                FOR UPDATE SKIP LOCKED
            )
            RETURNING *
            """)
    List<OutboxEventEntity> claimPendingBatch(
            @Param("instanceId") String instanceId,
            @Param("batchSize") int batchSize,
            @Param("leaseSeconds") int leaseSeconds
    );

    @Modifying(flushAutomatically = true)
    @Query(nativeQuery = true, value = """
            UPDATE outbox_events
            SET status = 'PUBLISHED',
                published_at = NOW(),
                locked_until = NULL,
                locked_by = NULL,
                last_error = NULL
            WHERE id = :id
              AND status = 'PENDING'
              AND locked_by = :instanceId
            """)
    int markPublished(@Param("id") UUID id, @Param("instanceId") String instanceId);

    @Modifying(flushAutomatically = true)
    @Query(nativeQuery = true, value = """
            UPDATE outbox_events
            SET attempts = attempts + 1,
                next_attempt_at = :nextAttemptAt,
                locked_until = NULL,
                locked_by = NULL,
                last_error = :lastError
            WHERE id = :id
              AND status = 'PENDING'
              AND locked_by = :instanceId
            """)
    int markFailed(
            @Param("id") UUID id,
            @Param("instanceId") String instanceId,
            @Param("nextAttemptAt") Instant nextAttemptAt,
            @Param("lastError") String lastError
    );
}

package com.dibskart.order;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.UUID;

interface SagaProcessedEventRepository extends JpaRepository<SagaProcessedEventEntity, UUID> {

    @Modifying(flushAutomatically = true)
    @Query(nativeQuery = true, value = """
            INSERT INTO saga_processed_events (event_id, order_id, event_type, processed_at)
            VALUES (:eventId, :orderId, :eventType, NOW())
            ON CONFLICT (event_id) DO NOTHING
            """)
    int insertIfAbsent(
            @Param("eventId") UUID eventId,
            @Param("orderId") UUID orderId,
            @Param("eventType") String eventType
    );
}

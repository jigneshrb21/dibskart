package com.dibskart.outbox;

import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Service
class OutboxLeaseService {

    private final OutboxRepository outboxRepository;

    OutboxLeaseService(OutboxRepository outboxRepository) {
        this.outboxRepository = outboxRepository;
    }

    @Transactional
    List<OutboxEventEntity> claimBatch(String instanceId, int batchSize, int leaseSeconds) {
        return outboxRepository.claimPendingBatch(instanceId, batchSize, leaseSeconds);
    }

    @Transactional
    int markPublished(UUID id, String instanceId) {
        return outboxRepository.markPublished(id, instanceId);
    }

    @Transactional
    int markFailed(UUID id, String instanceId, Instant nextAttemptAt, String lastError) {
        return outboxRepository.markFailed(id, instanceId, nextAttemptAt, lastError);
    }
}

package com.dibskart.outbox;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Component
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);
    private static final int MAX_DRAIN_ITERATIONS = 20;
    private static final int MAX_ERROR_LENGTH = 500;

    private final OutboxLeaseService leaseService;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final OutboxProperties outboxProperties;
    private final KafkaTopicProperties topicProperties;
    private final String instanceId;

    @Autowired
    public OutboxPublisher(
            OutboxLeaseService leaseService,
            KafkaTemplate<String, String> kafkaTemplate,
            OutboxProperties outboxProperties,
            KafkaTopicProperties topicProperties,
            @Value("${spring.kafka.producer.properties.max.block.ms:1000}") long producerMaxBlockMs,
            @Value("${spring.kafka.producer.properties.delivery.timeout.ms:1200}") long producerDeliveryTimeoutMs
    ) {
        this(
                leaseService,
                kafkaTemplate,
                outboxProperties,
                topicProperties,
                producerMaxBlockMs,
                producerDeliveryTimeoutMs,
                "dibskart-" + UUID.randomUUID()
        );
    }

    OutboxPublisher(
            OutboxLeaseService leaseService,
            KafkaTemplate<String, String> kafkaTemplate,
            OutboxProperties outboxProperties,
            KafkaTopicProperties topicProperties,
            long producerMaxBlockMs,
            long producerDeliveryTimeoutMs,
            String instanceId
    ) {
        validateTimeoutBudget(outboxProperties, producerMaxBlockMs, producerDeliveryTimeoutMs);
        this.leaseService = leaseService;
        this.kafkaTemplate = kafkaTemplate;
        this.outboxProperties = outboxProperties;
        this.topicProperties = topicProperties;
        this.instanceId = instanceId;
    }

    static void validateTimeoutBudget(
            OutboxProperties outboxProperties,
            long producerMaxBlockMs,
            long producerDeliveryTimeoutMs
    ) {
        if (outboxProperties.batchSize() < 1) {
            throw new IllegalStateException("dibskart.outbox.batch-size must be >= 1");
        }
        if (outboxProperties.sendTimeoutMs() < producerDeliveryTimeoutMs) {
            throw new IllegalStateException(
                    "dibskart.outbox.send-timeout-ms (" + outboxProperties.sendTimeoutMs()
                            + ") must be >= delivery.timeout.ms (" + producerDeliveryTimeoutMs + ")"
            );
        }
        long worstCaseBatchMs = (long) outboxProperties.batchSize()
                * (producerMaxBlockMs + outboxProperties.sendTimeoutMs());
        long leaseMs = outboxProperties.leaseSeconds() * 1000L;
        if (worstCaseBatchMs >= leaseMs) {
            throw new IllegalStateException(
                    "Worst-case outbox batch duration (" + worstCaseBatchMs
                            + " ms) must be less than lease duration (" + leaseMs + " ms)"
            );
        }
    }

    @Scheduled(fixedDelayString = "${dibskart.outbox.poll-interval-ms:500}")
    public void scheduledPoll() {
        if (!outboxProperties.schedulerEnabled()) {
            return;
        }
        for (int i = 0; i < MAX_DRAIN_ITERATIONS; i++) {
            BatchResult result = publishPendingBatch();
            if (result.claimed() == 0 || result.succeeded() == 0 || result.claimed() < outboxProperties.batchSize()) {
                break;
            }
        }
    }

    public BatchResult publishPendingBatch() {
        List<OutboxEventEntity> batch = leaseService.claimBatch(
                instanceId,
                outboxProperties.batchSize(),
                outboxProperties.leaseSeconds()
        );
        if (batch.isEmpty()) {
            return new BatchResult(0, 0);
        }

        int succeeded = 0;

        for (OutboxEventEntity event : batch) {
            try {
                String topic = resolveTopic(event.getEventType());
                ProducerRecord<String, String> record = new ProducerRecord<>(
                        topic,
                        event.getAggregateId().toString(),
                        event.getPayload()
                );
                record.headers().add("eventId", event.getId().toString().getBytes(StandardCharsets.UTF_8));
                record.headers().add("eventType", event.getEventType().getBytes(StandardCharsets.UTF_8));
                record.headers().add("aggregateType", event.getAggregateType().getBytes(StandardCharsets.UTF_8));

                kafkaTemplate.send(record).get(outboxProperties.sendTimeoutMs(), TimeUnit.MILLISECONDS);

                int updated = leaseService.markPublished(event.getId(), instanceId);
                if (updated == 1) {
                    succeeded++;
                } else {
                    log.warn("Skipped markPublished for outbox event {} because lock owner {} lost lease",
                            event.getId(), instanceId);
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                recordFailure(event, ex);
                break;
            } catch (Exception ex) {
                recordFailure(event, ex);
            }
        }

        return new BatchResult(batch.size(), succeeded);
    }

    String getInstanceId() {
        return instanceId;
    }

    private String resolveTopic(String eventType) {
        var topics = topicProperties.topics();
        return switch (eventType) {
            case "OrderConfirmed" -> topics.orderEvents();
            case "PaymentRequested", "PaymentRefundRequested" -> topics.paymentRequests();
            case "PaymentSucceeded", "PaymentFailed" -> topics.paymentResults();
            case "OrderNotificationRequested" -> topics.notifications();
            default -> throw new IllegalStateException("Unsupported outbox eventType: " + eventType);
        };
    }

    private void recordFailure(OutboxEventEntity event, Exception ex) {
        long backoffMs = computeBackoffMs(event.getAttempts());
        String message = ex.getMessage() == null ? ex.getClass().getSimpleName() : ex.getMessage();
        if (message.length() > MAX_ERROR_LENGTH) {
            message = message.substring(0, MAX_ERROR_LENGTH);
        }
        log.warn("Failed publishing outbox event {} (attempt {}, instance {}): {}",
                event.getId(), event.getAttempts() + 1, instanceId, message);
        leaseService.markFailed(event.getId(), instanceId, backoffMs, message);
    }

    private long computeBackoffMs(int previousAttempts) {
        int shift = Math.min(previousAttempts, 10);
        long delay = outboxProperties.retryInitialBackoffMs() * (1L << shift);
        return Math.min(delay, outboxProperties.retryMaxBackoffMs());
    }

    public record BatchResult(int claimed, int succeeded) {
    }
}

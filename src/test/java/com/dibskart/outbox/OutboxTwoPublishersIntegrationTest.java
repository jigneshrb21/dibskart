package com.dibskart.outbox;

import com.dibskart.AbstractPhase2IntegrationTest;
import com.dibskart.order.OrderResponse;
import com.dibskart.product.ProductResponse;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@TestPropertySource(properties = {
        "dibskart.outbox.scheduler-enabled=false",
        "dibskart.outbox.batch-size=5",
        "dibskart.payment.expiry-scheduler-enabled=false",
        "dibskart.payment.recovery-scheduler-enabled=false"
})
class OutboxTwoPublishersIntegrationTest extends AbstractPhase2IntegrationTest {

    @Autowired
    private OutboxLeaseService leaseService;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private OutboxProperties outboxProperties;

    @Autowired
    private KafkaTopicProperties topicProperties;

    @Value("${spring.kafka.producer.properties.max.block.ms:1000}")
    private long producerMaxBlockMs;

    @Value("${spring.kafka.producer.properties.delivery.timeout.ms:1200}")
    private long producerDeliveryTimeoutMs;

    @Test
    void twoPublishersOnSameDatabasePublishEachEventOnce() throws Exception {
        ProductResponse product = createProductAndAddStock("P2-TWO-PUB", 50);

        int totalOrders = 25;
        Set<String> orderIdStrings = new HashSet<>();
        for (int i = 0; i < totalOrders; i++) {
            ResponseEntity<OrderResponse> res = placeOrder(product.id(), 1, "two-pub-order-" + i);
            assertThat(res.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            orderIdStrings.add(res.getBody().id().toString());
        }

        OutboxPublisher publisherA = new OutboxPublisher(
                leaseService, kafkaTemplate, outboxProperties, topicProperties,
                producerMaxBlockMs, producerDeliveryTimeoutMs, "app-instance-a"
        );
        OutboxPublisher publisherB = new OutboxPublisher(
                leaseService, kafkaTemplate, outboxProperties, topicProperties,
                producerMaxBlockMs, producerDeliveryTimeoutMs, "app-instance-b"
        );

        try (KafkaConsumer<String, String> topicConsumer =
                     createConsumerAtEnd("two-pub-verifier-" + UUID.randomUUID(), "orders.events")) {
            CountDownLatch startLatch = new CountDownLatch(1);
            try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
                Callable<Integer> runnerA = () -> drainAsPublisher(publisherA, startLatch, totalOrders);
                Callable<Integer> runnerB = () -> drainAsPublisher(publisherB, startLatch, totalOrders);
                Future<Integer> futureA = executor.submit(runnerA);
                Future<Integer> futureB = executor.submit(runnerB);

                startLatch.countDown();
                int publishedByA = futureA.get();
                int publishedByB = futureB.get();

                assertThat(publishedByA + publishedByB).isEqualTo(totalOrders * 4);
            }

            List<ConsumerRecord<String, String>> records = pollUntilMatchingCount(
                    topicConsumer,
                    Duration.ofSeconds(4),
                    totalOrders + 5,
                    r -> r.key() != null && orderIdStrings.contains(r.key())
            );
            assertThat(records).hasSize(totalOrders);
        }

        Integer publishedRows = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events WHERE status = 'PUBLISHED' AND locked_by IS NULL",
                Integer.class
        );
        assertThat(publishedRows).isEqualTo(totalOrders * 4);
        for (String eventType : List.of(
                "PaymentRequested", "PaymentSucceeded", "OrderConfirmed", "OrderNotificationRequested"
        )) {
            assertThat(jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM outbox_events WHERE status = 'PUBLISHED' AND event_type = ?",
                    Integer.class,
                    eventType
            )).isEqualTo(totalOrders);
        }

        awaitCondition(Duration.ofSeconds(15), "all 25 order activities recorded", () -> {
            Integer count = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM order_activity", Integer.class);
            return count != null && count == totalOrders;
        });
    }

    @Test
    void staleLockOwnerCannotMarkPublishedOrFailedAfterAnotherInstanceTakesLease() {
        ProductResponse product = createProductAndAddStock("P2-LEASE-FENCE", 5);
        ResponseEntity<OrderResponse> res = placeOrder(product.id(), 1, "lease-fence-order");
        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.CREATED);

        List<OutboxEventEntity> claimedByA = leaseService.claimBatch("instance-a", 10, 30);
        assertThat(claimedByA).hasSize(1);
        UUID eventId = claimedByA.get(0).getId();

        jdbcTemplate.update(
                "UPDATE outbox_events SET locked_until = NOW() - INTERVAL '5 seconds' WHERE id = ?",
                eventId
        );

        List<OutboxEventEntity> claimedByB = leaseService.claimBatch("instance-b", 10, 30);
        assertThat(claimedByB).hasSize(1);
        assertThat(claimedByB.get(0).getId()).isEqualTo(eventId);

        int stalePublish = leaseService.markPublished(eventId, "instance-a");
        int staleFail = leaseService.markFailed(eventId, "instance-a", 5_000L, "stale err");
        assertThat(stalePublish).isZero();
        assertThat(staleFail).isZero();

        String status = jdbcTemplate.queryForObject(
                "SELECT status FROM outbox_events WHERE id = ?",
                String.class,
                eventId
        );
        String currentOwner = jdbcTemplate.queryForObject(
                "SELECT locked_by FROM outbox_events WHERE id = ?",
                String.class,
                eventId
        );
        assertThat(status).isEqualTo("PENDING");
        assertThat(currentOwner).isEqualTo("instance-b");

        assertThat(leaseService.markPublished(eventId, "instance-b")).isEqualTo(1);
    }

    @Test
    void twoInstancesClaimDisjointBatchesBeforeEitherMarksAny() {
        ProductResponse product = createProductAndAddStock("P2-DISJOINT-CLAIM", 10);
        for (int i = 0; i < 10; i++) {
            ResponseEntity<OrderResponse> res = placeOrder(product.id(), 1, "disjoint-claim-" + i);
            assertThat(res.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        }

        List<OutboxEventEntity> claimedByA = leaseService.claimBatch("instance-a", 5, 30);
        List<OutboxEventEntity> claimedByB = leaseService.claimBatch("instance-b", 5, 30);

        Set<UUID> eventIdsA = claimedByA.stream().map(OutboxEventEntity::getId).collect(Collectors.toSet());
        Set<UUID> eventIdsB = claimedByB.stream().map(OutboxEventEntity::getId).collect(Collectors.toSet());

        assertThat(eventIdsA).hasSize(5);
        assertThat(eventIdsB).hasSize(5);
        assertThat(eventIdsA).doesNotContainAnyElementsOf(eventIdsB);

        // Outbox scheduler is disabled in this test class; release the claimed rows so no PENDING outbox rows remain.
        for (OutboxEventEntity claimed : claimedByA) {
            assertThat(leaseService.markPublished(claimed.getId(), "instance-a")).isEqualTo(1);
        }
        for (OutboxEventEntity claimed : claimedByB) {
            assertThat(leaseService.markPublished(claimed.getId(), "instance-b")).isEqualTo(1);
        }
    }

    private int drainAsPublisher(OutboxPublisher publisher, CountDownLatch startLatch, int totalOrders) throws Exception {
        startLatch.await();
        long deadlineNanos = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        int totalSucceeded = 0;
        while (System.nanoTime() < deadlineNanos) {
            OutboxPublisher.BatchResult result = publisher.publishPendingBatch();
            totalSucceeded += result.succeeded();
            if (result.claimed() == 0) {
                Integer remaining = jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM outbox_events WHERE status = 'PENDING'",
                        Integer.class
                );
                Integer activities = jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM order_activity",
                        Integer.class
                );
                if (remaining != null && remaining == 0 && activities != null && activities == totalOrders) {
                    return totalSucceeded;
                }
                Thread.sleep(25);
            }
        }
        throw new AssertionError("Outbox drain loop exceeded 30-second deadline for " + publisher.getInstanceId());
    }
}

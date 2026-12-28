package com.dibskart;

import com.dibskart.activity.OrderActivityService;
import com.dibskart.common.error.ApiError;
import com.dibskart.common.event.OrderConfirmedEvent;
import com.dibskart.order.OrderResponse;
import com.dibskart.order.OrderStatus;
import com.dibskart.order.PlaceOrderRequest;
import com.dibskart.product.ProductResponse;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@TestPropertySource(properties = {
        "dibskart.payment.expiry-scheduler-enabled=false",
        "dibskart.payment.recovery-scheduler-enabled=false"
})
class Phase2ReliableEventsIntegrationTest extends AbstractPhase2IntegrationTest {

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @MockitoSpyBean
    private OrderActivityService orderActivityService;

    @Test
    void topicsAreCreatedExplicitlyWithEqualPartitions() throws Exception {
        try (AdminClient admin = AdminClient.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()
        ))) {
            Map<String, TopicDescription> descriptions = admin
                    .describeTopics(List.of("orders.events", "orders.events.DLT"))
                    .allTopicNames()
                    .get();

            assertThat(descriptions).containsKeys("orders.events", "orders.events.DLT");
            assertThat(descriptions.get("orders.events").partitions()).hasSize(3);
            assertThat(descriptions.get("orders.events.DLT").partitions()).hasSize(3);
        }
    }

    @Test
    void kafkaDownAllowsOrdersAndDeliversEventsAfterContainerUnpauses() throws Exception {
        ProductResponse product = createProductAndAddStock("P2-KAFKA-DOWN", 5);

        String containerId = KAFKA.getContainerId();
        boolean paused = false;
        try {
            KAFKA.getDockerClient().pauseContainerCmd(containerId).exec();
            paused = true;

            ResponseEntity<OrderResponse> order1 = placeOrder(product.id(), 1, "kafka-down-1");
            ResponseEntity<OrderResponse> order2 = placeOrder(product.id(), 2, "kafka-down-2");

            assertThat(order1.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            assertThat(order2.getStatusCode()).isEqualTo(HttpStatus.CREATED);
            assertThat(order1.getBody().status()).isEqualTo(OrderStatus.PENDING_PAYMENT);
            assertThat(order2.getBody().status()).isEqualTo(OrderStatus.PENDING_PAYMENT);
            UUID orderId1 = order1.getBody().id();
            UUID orderId2 = order2.getBody().id();

            awaitCondition(Duration.ofSeconds(10), "outbox attempts recorded while Kafka is paused", () -> {
                Integer failedAttempts = jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM outbox_events WHERE aggregate_id IN (?, ?) AND status = 'PENDING' AND attempts >= 1",
                        Integer.class,
                        orderId1,
                        orderId2
                );
                return failedAttempts != null && failedAttempts == 2;
            });

            Integer activityWhileDown = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM order_activity WHERE order_id IN (?, ?)",
                    Integer.class,
                    orderId1,
                    orderId2
            );
            assertThat(activityWhileDown).isZero();

            KAFKA.getDockerClient().unpauseContainerCmd(containerId).exec();
            paused = false;

            awaitCondition(Duration.ofSeconds(25), "all 8 outbox events published after Kafka unpauses", () -> {
                Integer published = jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM outbox_events WHERE aggregate_id IN (?, ?) AND status = 'PUBLISHED' AND published_at IS NOT NULL",
                        Integer.class,
                        orderId1,
                        orderId2
                );
                return published != null && published == 8;
            });

            for (String eventType : List.of(
                    "PaymentRequested", "PaymentSucceeded", "OrderConfirmed", "OrderNotificationRequested"
            )) {
                assertThat(jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM outbox_events WHERE aggregate_id IN (?, ?) AND event_type = ?",
                        Integer.class,
                        orderId1,
                        orderId2,
                        eventType
                )).isEqualTo(2);
            }

            awaitCondition(Duration.ofSeconds(15), "order activity recorded after Kafka unpauses", () -> {
                Integer recorded = jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM order_activity WHERE order_id IN (?, ?)",
                        Integer.class,
                        orderId1,
                        orderId2
                );
                return recorded != null && recorded == 2;
            });
        } finally {
            if (paused) {
                KAFKA.getDockerClient().unpauseContainerCmd(containerId).exec();
            }
        }
    }

    @Test
    void duplicateDeliveryHasSingleEffect() throws Exception {
        ProductResponse product = createProductAndAddStock("P2-DUP-EVENT", 5);
        ResponseEntity<OrderResponse> orderRes = placeOrder(product.id(), 1, "dup-delivery-order");
        assertThat(orderRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        UUID orderId = orderRes.getBody().id();

        awaitCondition(Duration.ofSeconds(15), "initial activity recorded", () -> {
            Integer count = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM order_activity WHERE order_id = ?",
                    Integer.class,
                    orderId
            );
            return count != null && count == 1;
        });

        String payload = jdbcTemplate.queryForObject(
                "SELECT payload FROM outbox_events WHERE aggregate_id = ? AND event_type = 'OrderConfirmed'",
                String.class,
                orderId
        );
        UUID eventId = objectMapper.readValue(payload, OrderConfirmedEvent.class).eventId();

        try (KafkaConsumer<String, String> dltConsumer =
                     createConsumerAtEnd("dlt-dup-verifier-" + UUID.randomUUID(), "orders.events.DLT")) {
            kafkaTemplate.send("orders.events", orderId.toString(), payload).get();
            kafkaTemplate.send("orders.events", orderId.toString(), payload).get();

            verify(orderActivityService, timeout(15_000).times(3))
                    .recordActivity(argThat(e -> e != null && eventId.equals(e.eventId())));

            Integer activityCount = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM order_activity WHERE event_id = ?",
                    Integer.class,
                    eventId
            );
            assertThat(activityCount).isEqualTo(1);

            List<ConsumerRecord<String, String>> dltRecords = pollUntilMatchingCount(
                    dltConsumer,
                    Duration.ofSeconds(2),
                    1,
                    r -> orderId.toString().equals(r.key()) || payload.equals(r.value())
            );
            assertThat(dltRecords).isEmpty();
        }
    }

    @Test
    void failedAndRepeatedOrdersCreateNoExtraOutboxEvent() throws Exception {
        ProductResponse product = createProductAndAddStock("P2-NO-EXTRA", 1);

        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.setBearerAuth(getOrCreateDefaultCustomerToken());
        headers.set("Idempotency-Key", "insufficient-stock-key");
        ResponseEntity<ApiError> failed = restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(new PlaceOrderRequest(
                        List.of(new PlaceOrderRequest.OrderItemRequest(product.id(), 2))
                ), headers),
                ApiError.class
        );
        assertThat(failed.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM orders", Integer.class)).isZero();
        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM outbox_events", Integer.class)).isZero();

        String sharedKey = "repeated-order-key";
        int concurrent = 10;
        CountDownLatch ready = new CountDownLatch(concurrent);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<ResponseEntity<OrderResponse>>> futures = new ArrayList<>(concurrent);

        try (ExecutorService executor = Executors.newFixedThreadPool(concurrent)) {
            for (int i = 0; i < concurrent; i++) {
                Callable<ResponseEntity<OrderResponse>> task = () -> {
                    ready.countDown();
                    start.await();
                    return placeOrder(product.id(), 1, sharedKey);
                };
                futures.add(executor.submit(task));
            }
            ready.await();
            start.countDown();

            Set<UUID> orderIds = new java.util.HashSet<>();
            int createdCount = 0;
            for (Future<ResponseEntity<OrderResponse>> future : futures) {
                ResponseEntity<OrderResponse> res = future.get();
                assertThat(res.getStatusCode()).isIn(HttpStatus.CREATED, HttpStatus.OK);
                if (res.getStatusCode() == HttpStatus.CREATED) {
                    createdCount++;
                    assertThat(res.getBody().status()).isEqualTo(OrderStatus.PENDING_PAYMENT);
                } else {
                    assertThat(res.getBody().status()).isIn(OrderStatus.PENDING_PAYMENT, OrderStatus.CONFIRMED);
                }
                orderIds.add(res.getBody().id());
            }
            assertThat(createdCount).isEqualTo(1);
            assertThat(orderIds).hasSize(1);
        }

        ResponseEntity<OrderResponse> sequentialReplay = placeOrder(product.id(), 1, sharedKey);
        assertThat(sequentialReplay.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(sequentialReplay.getBody().status()).isIn(OrderStatus.PENDING_PAYMENT, OrderStatus.CONFIRMED);

        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM orders", Integer.class)).isEqualTo(1);

        UUID orderId = sequentialReplay.getBody().id();
        awaitCondition(Duration.ofSeconds(15), "single activity recorded for repeated order", () -> {
            Integer count = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM order_activity WHERE order_id = ?",
                    Integer.class,
                    orderId
            );
            return count != null && count == 1;
        });

        awaitCondition(Duration.ofSeconds(10), "all 4 saga outbox events published", () -> {
            Integer published = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM outbox_events WHERE status = 'PUBLISHED'",
                    Integer.class
            );
            return published != null && published == 4;
        });

        assertThat(jdbcTemplate.queryForObject("SELECT COUNT(*) FROM outbox_events", Integer.class)).isEqualTo(4);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events WHERE event_type = 'PaymentRequested'", Integer.class
        )).isEqualTo(1);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events WHERE event_type = 'PaymentSucceeded'", Integer.class
        )).isEqualTo(1);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events WHERE event_type = 'OrderConfirmed'", Integer.class
        )).isEqualTo(1);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events WHERE event_type = 'OrderNotificationRequested'", Integer.class
        )).isEqualTo(1);
    }

    @Test
    void badMessagesGoStraightToDeadLetterTopic() throws Exception {
        String malformedKey = "bad-json-" + UUID.randomUUID();
        String malformedBody = "{not-valid-json";
        String invalidEnvelopeKey = "bad-envelope-" + UUID.randomUUID();
        String invalidEnvelopeBody = "{\"eventType\":\"OrderConfirmed\",\"aggregateId\":\"" + UUID.randomUUID() + "\"}";

        try (KafkaConsumer<String, String> dltConsumer =
                     createConsumerAtEnd("dlt-verifier-" + UUID.randomUUID(), "orders.events.DLT")) {
            kafkaTemplate.send("orders.events", malformedKey, malformedBody).get();
            kafkaTemplate.send("orders.events", invalidEnvelopeKey, invalidEnvelopeBody).get();

            List<ConsumerRecord<String, String>> dltRecords = pollUntilMatchingCount(
                    dltConsumer,
                    Duration.ofSeconds(10),
                    2,
                    r -> malformedKey.equals(r.key()) || invalidEnvelopeKey.equals(r.key())
            );

            Set<String> keys = dltRecords.stream().map(ConsumerRecord::key).collect(Collectors.toSet());
            assertThat(keys).containsExactlyInAnyOrder(malformedKey, invalidEnvelopeKey);
            assertThat(dltRecords)
                    .extracting(ConsumerRecord::value)
                    .containsExactlyInAnyOrder(malformedBody, invalidEnvelopeBody);
        }

        Integer activityCount = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM order_activity", Integer.class);
        assertThat(activityCount).isZero();
    }

    @Test
    void temporaryDatabaseErrorRetriesWithBackoffAndSucceedsWithoutReachingDlt() throws Exception {
        ProductResponse product = createProductAndAddStock("P2-TRANSIENT-DB", 5);

        UUID eventId = UUID.randomUUID();
        UUID orderId = UUID.randomUUID();
        OrderConfirmedEvent event = new OrderConfirmedEvent(
                eventId,
                OrderConfirmedEvent.EVENT_TYPE,
                OrderConfirmedEvent.AGGREGATE_TYPE,
                orderId,
                Instant.now(),
                new OrderConfirmedEvent.Payload(orderId, product.id(), 1, 2500L, 2500L, "USD", "CONFIRMED")
        );

        AtomicInteger attempts = new AtomicInteger(0);
        doAnswer(invocation -> {
            if (attempts.incrementAndGet() <= 2) {
                throw new TransientDataAccessResourceException("Simulated temporary PostgreSQL failure");
            }
            return invocation.callRealMethod();
        }).when(orderActivityService).recordActivity(argThat(e -> e != null && eventId.equals(e.eventId())));

        try (KafkaConsumer<String, String> dltConsumer =
                     createConsumerAtEnd("dlt-transient-verifier-" + UUID.randomUUID(), "orders.events.DLT")) {
            String payload = objectMapper.writeValueAsString(event);
            kafkaTemplate.send("orders.events", orderId.toString(), payload).get();

            awaitCondition(Duration.ofSeconds(15), "activity recorded after transient DB retries", () -> {
                Integer count = jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM order_activity WHERE event_id = ?",
                        Integer.class,
                        eventId
                );
                return count != null && count == 1;
            });

            verify(orderActivityService, times(3))
                    .recordActivity(argThat(e -> e != null && eventId.equals(e.eventId())));

            List<ConsumerRecord<String, String>> dltRecords = pollUntilMatchingCount(
                    dltConsumer,
                    Duration.ofSeconds(2),
                    1,
                    r -> orderId.toString().equals(r.key())
            );
            assertThat(dltRecords).isEmpty();
        }
    }
}

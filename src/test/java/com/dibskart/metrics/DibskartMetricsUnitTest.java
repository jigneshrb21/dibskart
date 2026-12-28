package com.dibskart.metrics;

import com.dibskart.outbox.KafkaTopicProperties;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class DibskartMetricsUnitTest {

    private static final KafkaTopicProperties TOPIC_PROPS = new KafkaTopicProperties(
            new KafkaTopicProperties.Topics(
                    "orders.events",
                    "orders.events.DLT",
                    "payments.requests",
                    "payments.requests.DLT",
                    "payments.results",
                    "payments.results.DLT",
                    "notifications",
                    "notifications.DLT",
                    3,
                    1
            ),
            new KafkaTopicProperties.Consumer(
                    "dibskart-payment-processor",
                    "dibskart-order-saga",
                    "dibskart-notifications",
                    new KafkaTopicProperties.Consumer.Retry(1000, 2.0, 10000, 4)
            )
    );

    private SimpleMeterRegistry registry;
    private DibskartMetrics metrics;

    @BeforeEach
    void setUp() {
        registry = new SimpleMeterRegistry();
        metrics = new DibskartMetrics(registry, TOPIC_PROPS, "dibskart-order-activity");
    }

    @Test
    void preRegistersAllCountersAtZeroAtStartup() {
        for (String outcome : new String[]{"placed", "confirmed", "cancelled", "expired"}) {
            assertThat(registry.find(DibskartMetrics.ORDERS_OUTCOMES).tag("outcome", outcome).counter())
                    .isNotNull()
                    .extracting(c -> c.count())
                    .isEqualTo(0.0);
        }
        for (String outcome : new String[]{"succeeded", "declined"}) {
            assertThat(registry.find(DibskartMetrics.PAYMENTS_OUTCOMES).tag("outcome", outcome).counter())
                    .isNotNull()
                    .extracting(c -> c.count())
                    .isEqualTo(0.0);
        }
        assertThat(registry.find(DibskartMetrics.REFUNDS_OUTCOMES).tag("outcome", "completed").counter())
                .isNotNull()
                .extracting(c -> c.count())
                .isEqualTo(0.0);
        for (String dlt : new String[]{
                "orders.events.DLT", "payments.requests.DLT", "payments.results.DLT", "notifications.DLT"
        }) {
            assertThat(registry.find(DibskartMetrics.KAFKA_DLT_MESSAGES).tag("topic", dlt).counter())
                    .isNotNull()
                    .extracting(c -> c.count())
                    .isEqualTo(0.0);
        }
        for (String type : new String[]{
                "ORDER_CONFIRMED", "ORDER_CANCELLED", "ORDER_EXPIRED", "REFUND_COMPLETED"
        }) {
            assertThat(registry.find(DibskartMetrics.NOTIFICATIONS_DELIVERY_FAILURES).tag("type", type).counter())
                    .isNotNull()
                    .extracting(c -> c.count())
                    .isEqualTo(0.0);
        }
        assertThat(registry.find(DibskartMetrics.REDIS_FALLBACKS)
                .tag("component", "catalog_cache").tag("operation", "version_read").counter())
                .isNotNull();
        assertThat(registry.find(DibskartMetrics.REDIS_FALLBACKS)
                .tag("component", "rate_limiter").tag("operation", "check").counter())
                .isNotNull();
        assertThat(registry.find(DibskartMetrics.RATE_LIMIT_REJECTIONS)
                .tag("endpoint", "register").counter())
                .isNotNull();
        assertThat(registry.find(DibskartMetrics.FLASHSALE_REJECTIONS)
                .tag("reason", "sold_out").counter())
                .isNotNull();
        assertThat(registry.find(DibskartMetrics.COLLECTOR_LAST_SUCCESS_TIMESTAMP)
                .tag("collector", "outbox").gauge())
                .isNotNull()
                .extracting(g -> g.value())
                .isEqualTo(0.0);
    }

    @Test
    @SuppressWarnings("unchecked")
    void outboxCollectorSetsNaNOnFailureInsteadOfLeavingStaleValue() {
        JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
        OutboxMetricsCollector collector = new OutboxMetricsCollector(
                jdbcTemplate,
                metrics,
                new MetricsProperties(false, 5000, 15000)
        );

        metrics.updateOutboxMetrics(7, 12.5);
        assertThat(registry.find(DibskartMetrics.OUTBOX_PENDING_COUNT).gauge().value()).isEqualTo(7.0);
        assertThat(registry.find(DibskartMetrics.OUTBOX_OLDEST_AGE_SECONDS).gauge().value()).isEqualTo(12.5);
        double successTs = registry.find(DibskartMetrics.COLLECTOR_LAST_SUCCESS_TIMESTAMP)
                .tag("collector", "outbox").gauge().value();
        assertThat(successTs).isGreaterThan(0.0);

        when(jdbcTemplate.queryForObject(eq(OutboxMetricsCollector.UNPUBLISHED_OUTBOX_STATS_SQL), any(RowMapper.class)))
                .thenThrow(new RuntimeException("DB unavailable"));
        collector.refreshOutboxMetrics();

        assertThat(registry.find(DibskartMetrics.OUTBOX_PENDING_COUNT).gauge().value()).isNaN();
        assertThat(registry.find(DibskartMetrics.OUTBOX_OLDEST_AGE_SECONDS).gauge().value()).isNaN();
        assertThat(registry.find(DibskartMetrics.COLLECTOR_LAST_SUCCESS_TIMESTAMP)
                .tag("collector", "outbox").gauge().value()).isEqualTo(successTs);
    }

    @Test
    void kafkaLagCollectorMarksNaNWhenBrokerUnreachable() {
        metrics.updateKafkaLag("dibskart-order-activity", "orders.events", 42L);
        assertThat(registry.find(DibskartMetrics.KAFKA_CONSUMER_LAG)
                .tag("group", "dibskart-order-activity").tag("topic", "orders.events").gauge().value())
                .isEqualTo(42.0);

        try (KafkaLagMetricsCollector collector = new KafkaLagMetricsCollector(
                "127.0.0.1:1",
                metrics,
                new MetricsProperties(false, 5000, 15000)
        )) {
            collector.refreshKafkaLagMetrics();
        }

        assertThat(registry.find(DibskartMetrics.KAFKA_CONSUMER_LAG)
                .tag("group", "dibskart-order-activity").tag("topic", "orders.events").gauge().value())
                .isNaN();
        assertThat(registry.find(DibskartMetrics.COLLECTOR_LAST_SUCCESS_TIMESTAMP)
                .tag("collector", "kafka_lag").gauge().value())
                .isEqualTo(0.0);
    }

    @Test
    void kafkaLagCollectorReusesSingleAdminClientAcrossPollsFailuresRecoveryAndClosesOnShutdown() {
        AdminClient admin = mock(AdminClient.class);
        AtomicInteger createdCount = new AtomicInteger(0);

        Node node = new Node(1, "localhost", 9092);
        Map<String, TopicDescription> descriptions = Map.of(
                "orders.events", new TopicDescription("orders.events", false,
                        List.of(new TopicPartitionInfo(0, node, List.of(node), List.of(node)))),
                "payments.requests", new TopicDescription("payments.requests", false,
                        List.of(new TopicPartitionInfo(0, node, List.of(node), List.of(node)))),
                "payments.results", new TopicDescription("payments.results", false,
                        List.of(new TopicPartitionInfo(0, node, List.of(node), List.of(node)))),
                "notifications", new TopicDescription("notifications", false,
                        List.of(new TopicPartitionInfo(0, node, List.of(node), List.of(node))))
        );

        DescribeTopicsResult okDescribe = mock(DescribeTopicsResult.class);
        when(okDescribe.allTopicNames()).thenReturn(KafkaFuture.completedFuture(descriptions));
        DescribeTopicsResult failedDescribe = mock(DescribeTopicsResult.class);
        when(failedDescribe.allTopicNames()).thenThrow(new RuntimeException("Broker temporarily down"));

        ListOffsetsResult offsetsResult = mock(ListOffsetsResult.class);
        when(offsetsResult.all()).thenReturn(KafkaFuture.completedFuture(Map.of(
                new TopicPartition("orders.events", 0),
                new ListOffsetsResult.ListOffsetsResultInfo(10L, 0L, java.util.Optional.empty()),
                new TopicPartition("payments.requests", 0),
                new ListOffsetsResult.ListOffsetsResultInfo(5L, 0L, java.util.Optional.empty()),
                new TopicPartition("payments.results", 0),
                new ListOffsetsResult.ListOffsetsResultInfo(3L, 0L, java.util.Optional.empty()),
                new TopicPartition("notifications", 0),
                new ListOffsetsResult.ListOffsetsResultInfo(2L, 0L, java.util.Optional.empty())
        )));

        ListConsumerGroupOffsetsResult committedResult = mock(ListConsumerGroupOffsetsResult.class);
        when(committedResult.partitionsToOffsetAndMetadata()).thenReturn(KafkaFuture.completedFuture(Map.of(
                new TopicPartition("orders.events", 0), new OffsetAndMetadata(7L),
                new TopicPartition("payments.requests", 0), new OffsetAndMetadata(5L),
                new TopicPartition("payments.results", 0), new OffsetAndMetadata(1L),
                new TopicPartition("notifications", 0), new OffsetAndMetadata(2L)
        )));

        when(admin.describeTopics(anyCollection()))
                .thenReturn(okDescribe)
                .thenReturn(failedDescribe)
                .thenReturn(okDescribe);
        when(admin.listOffsets(anyMap())).thenReturn(offsetsResult);
        when(admin.listConsumerGroupOffsets(anyString())).thenReturn(committedResult);

        KafkaLagMetricsCollector collector = new KafkaLagMetricsCollector(
                () -> {
                    createdCount.incrementAndGet();
                    return admin;
                },
                metrics,
                new MetricsProperties(false, 5000, 15000)
        );

        // Poll 1: succeeds and populates lag + success timestamp.
        collector.refreshKafkaLagMetrics();
        assertThat(createdCount.get()).isEqualTo(1);
        assertThat(registry.find(DibskartMetrics.KAFKA_CONSUMER_LAG)
                .tag("group", "dibskart-order-activity").tag("topic", "orders.events").gauge().value())
                .isEqualTo(3.0);
        double firstSuccessTs = registry.find(DibskartMetrics.COLLECTOR_LAST_SUCCESS_TIMESTAMP)
                .tag("collector", "kafka_lag").gauge().value();
        assertThat(firstSuccessTs).isGreaterThan(0.0);
        verify(admin, never()).close(any(Duration.class));

        // Poll 2: fails -> marks lag NaN without advancing timestamp or closing/recreating AdminClient.
        collector.refreshKafkaLagMetrics();
        assertThat(createdCount.get()).isEqualTo(1);
        assertThat(registry.find(DibskartMetrics.KAFKA_CONSUMER_LAG)
                .tag("group", "dibskart-order-activity").tag("topic", "orders.events").gauge().value())
                .isNaN();
        assertThat(registry.find(DibskartMetrics.COLLECTOR_LAST_SUCCESS_TIMESTAMP)
                .tag("collector", "kafka_lag").gauge().value())
                .isEqualTo(firstSuccessTs);

        // Poll 3: broker recovers -> same AdminClient succeeds again.
        collector.refreshKafkaLagMetrics();
        assertThat(createdCount.get()).isEqualTo(1);
        assertThat(registry.find(DibskartMetrics.KAFKA_CONSUMER_LAG)
                .tag("group", "dibskart-order-activity").tag("topic", "orders.events").gauge().value())
                .isEqualTo(3.0);
        verify(admin, never()).close(any(Duration.class));

        // Shutdown closes the reused AdminClient exactly once.
        collector.close();
        collector.close();
        verify(admin, times(1)).close(any(Duration.class));
    }

    @Test
    void kafkaLagCollectorRecreatesAdminClientAfterClosedClientException() {
        AdminClient broken = mock(AdminClient.class);
        AdminClient replacement = mock(AdminClient.class);
        AtomicInteger createdCount = new AtomicInteger(0);

        DescribeTopicsResult closedDescribe = mock(DescribeTopicsResult.class);
        when(closedDescribe.allTopicNames())
                .thenThrow(new IllegalStateException("Client closed", new java.nio.channels.ClosedChannelException()));
        when(broken.describeTopics(anyCollection())).thenReturn(closedDescribe);

        Node node = new Node(1, "localhost", 9092);
        Map<String, TopicDescription> descriptions = Map.of(
                "orders.events", new TopicDescription("orders.events", false,
                        List.of(new TopicPartitionInfo(0, node, List.of(node), List.of(node)))),
                "payments.requests", new TopicDescription("payments.requests", false,
                        List.of(new TopicPartitionInfo(0, node, List.of(node), List.of(node)))),
                "payments.results", new TopicDescription("payments.results", false,
                        List.of(new TopicPartitionInfo(0, node, List.of(node), List.of(node)))),
                "notifications", new TopicDescription("notifications", false,
                        List.of(new TopicPartitionInfo(0, node, List.of(node), List.of(node))))
        );
        DescribeTopicsResult okDescribe = mock(DescribeTopicsResult.class);
        when(okDescribe.allTopicNames()).thenReturn(KafkaFuture.completedFuture(descriptions));
        when(replacement.describeTopics(anyCollection())).thenReturn(okDescribe);

        ListOffsetsResult offsetsResult = mock(ListOffsetsResult.class);
        when(offsetsResult.all()).thenReturn(KafkaFuture.completedFuture(Map.of(
                new TopicPartition("orders.events", 0),
                new ListOffsetsResult.ListOffsetsResultInfo(4L, 0L, java.util.Optional.empty()),
                new TopicPartition("payments.requests", 0),
                new ListOffsetsResult.ListOffsetsResultInfo(0L, 0L, java.util.Optional.empty()),
                new TopicPartition("payments.results", 0),
                new ListOffsetsResult.ListOffsetsResultInfo(0L, 0L, java.util.Optional.empty()),
                new TopicPartition("notifications", 0),
                new ListOffsetsResult.ListOffsetsResultInfo(0L, 0L, java.util.Optional.empty())
        )));
        ListConsumerGroupOffsetsResult committedResult = mock(ListConsumerGroupOffsetsResult.class);
        when(committedResult.partitionsToOffsetAndMetadata()).thenReturn(KafkaFuture.completedFuture(Map.of()));
        when(replacement.listOffsets(anyMap())).thenReturn(offsetsResult);
        when(replacement.listConsumerGroupOffsets(anyString())).thenReturn(committedResult);

        try (KafkaLagMetricsCollector collector = new KafkaLagMetricsCollector(
                () -> createdCount.getAndIncrement() == 0 ? broken : replacement,
                metrics,
                new MetricsProperties(false, 5000, 15000)
        )) {
            collector.refreshKafkaLagMetrics();
            assertThat(registry.find(DibskartMetrics.KAFKA_CONSUMER_LAG)
                    .tag("group", "dibskart-order-activity").tag("topic", "orders.events").gauge().value())
                    .isNaN();
            verify(broken, times(1)).close(any(Duration.class));

            collector.refreshKafkaLagMetrics();
            assertThat(createdCount.get()).isEqualTo(2);
            assertThat(registry.find(DibskartMetrics.KAFKA_CONSUMER_LAG)
                    .tag("group", "dibskart-order-activity").tag("topic", "orders.events").gauge().value())
                    .isEqualTo(4.0);
        }
        verify(replacement, times(1)).close(any(Duration.class));
    }
}

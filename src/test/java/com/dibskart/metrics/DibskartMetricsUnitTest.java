package com.dibskart.metrics;

import com.dibskart.outbox.KafkaTopicProperties;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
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

        KafkaLagMetricsCollector collector = new KafkaLagMetricsCollector(
                "127.0.0.1:1",
                metrics,
                new MetricsProperties(false, 5000, 15000)
        );
        collector.refreshKafkaLagMetrics();

        assertThat(registry.find(DibskartMetrics.KAFKA_CONSUMER_LAG)
                .tag("group", "dibskart-order-activity").tag("topic", "orders.events").gauge().value())
                .isNaN();
        assertThat(registry.find(DibskartMetrics.COLLECTOR_LAST_SUCCESS_TIMESTAMP)
                .tag("collector", "kafka_lag").gauge().value())
                .isEqualTo(0.0);
    }
}

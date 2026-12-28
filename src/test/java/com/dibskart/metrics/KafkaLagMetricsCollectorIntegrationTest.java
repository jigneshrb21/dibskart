package com.dibskart.metrics;

import com.dibskart.outbox.KafkaTopicProperties;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaLagMetricsCollectorIntegrationTest {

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

    @Test
    void reusesSingleAdminClientAndRecoversAfterKafkaPauseAndUnpause() throws Exception {
        try (KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("apache/kafka:3.8.1"))) {
            kafka.start();
            try (AdminClient setup = AdminClient.create(Map.of(
                    AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers()
            ))) {
                setup.createTopics(List.of(
                        new NewTopic("orders.events", 3, (short) 1),
                        new NewTopic("payments.requests", 3, (short) 1),
                        new NewTopic("payments.results", 3, (short) 1),
                        new NewTopic("notifications", 3, (short) 1)
                )).all().get(10, TimeUnit.SECONDS);
            }

            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            DibskartMetrics metrics = new DibskartMetrics(registry, TOPIC_PROPS, "dibskart-order-activity");

            try (KafkaLagMetricsCollector collector = new KafkaLagMetricsCollector(
                    kafka.getBootstrapServers(),
                    metrics,
                    new MetricsProperties(false, 5000, 15000)
            )) {
                collector.refreshKafkaLagMetrics();
                assertThat(registry.find(DibskartMetrics.KAFKA_CONSUMER_LAG)
                        .tag("group", "dibskart-order-activity").tag("topic", "orders.events").gauge().value())
                        .isEqualTo(0.0);
                double tsAfterFirst = registry.find(DibskartMetrics.COLLECTOR_LAST_SUCCESS_TIMESTAMP)
                        .tag("collector", "kafka_lag").gauge().value();
                assertThat(tsAfterFirst).isGreaterThan(0.0);

                // Pause broker to simulate outage: lag must turn NaN and last-success timestamp must not advance.
                kafka.getDockerClient().pauseContainerCmd(kafka.getContainerId()).exec();
                try {
                    collector.refreshKafkaLagMetrics();
                    assertThat(registry.find(DibskartMetrics.KAFKA_CONSUMER_LAG)
                            .tag("group", "dibskart-order-activity").tag("topic", "orders.events").gauge().value())
                            .isNaN();
                    assertThat(registry.find(DibskartMetrics.COLLECTOR_LAST_SUCCESS_TIMESTAMP)
                            .tag("collector", "kafka_lag").gauge().value())
                            .isEqualTo(tsAfterFirst);
                } finally {
                    kafka.getDockerClient().unpauseContainerCmd(kafka.getContainerId()).exec();
                }

                // Wait with a generous deadline for the same reused AdminClient to reconnect after unpause.
                long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
                double recoveredLag = Double.NaN;
                double recoveredTs = tsAfterFirst;
                while (System.nanoTime() < deadline) {
                    collector.refreshKafkaLagMetrics();
                    recoveredLag = registry.find(DibskartMetrics.KAFKA_CONSUMER_LAG)
                            .tag("group", "dibskart-order-activity").tag("topic", "orders.events").gauge().value();
                    recoveredTs = registry.find(DibskartMetrics.COLLECTOR_LAST_SUCCESS_TIMESTAMP)
                            .tag("collector", "kafka_lag").gauge().value();
                    if (!Double.isNaN(recoveredLag) && recoveredLag == 0.0 && recoveredTs >= tsAfterFirst) {
                        break;
                    }
                    Thread.sleep(200);
                }
                assertThat(recoveredLag).isEqualTo(0.0);
                assertThat(recoveredTs).isGreaterThanOrEqualTo(tsAfterFirst);
            }
        }
    }
}

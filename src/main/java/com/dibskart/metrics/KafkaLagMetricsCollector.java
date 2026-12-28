package com.dibskart.metrics;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Component
public class KafkaLagMetricsCollector {

    private static final Logger log = LoggerFactory.getLogger(KafkaLagMetricsCollector.class);
    private static final long ADMIN_TIMEOUT_SECONDS = 5L;

    private final String bootstrapServers;
    private final DibskartMetrics metrics;
    private final MetricsProperties properties;

    KafkaLagMetricsCollector(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            DibskartMetrics metrics,
            MetricsProperties properties
    ) {
        this.bootstrapServers = bootstrapServers;
        this.metrics = metrics;
        this.properties = properties;
    }

    @Scheduled(fixedDelayString = "${dibskart.metrics.kafka-lag-poll-interval-ms:15000}")
    public void scheduledRefresh() {
        if (!properties.schedulersEnabled()) {
            return;
        }
        refreshKafkaLagMetrics();
    }

    public void refreshKafkaLagMetrics() {
        List<DibskartMetrics.GroupTopicKey> monitored = metrics.monitoredKafkaGroups();
        if (monitored.isEmpty()) {
            return;
        }

        Map<String, Object> adminProps = Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 3000,
                AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 4000
        );

        try (AdminClient admin = AdminClient.create(adminProps)) {
            List<String> topics = monitored.stream()
                    .map(DibskartMetrics.GroupTopicKey::topic)
                    .distinct()
                    .toList();

            Map<String, TopicDescription> descriptions = admin.describeTopics(topics)
                    .allTopicNames()
                    .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);

            Map<DibskartMetrics.GroupTopicKey, List<TopicPartition>> partitionsByKey = new LinkedHashMap<>();
            List<TopicPartition> allPartitions = new ArrayList<>();
            for (DibskartMetrics.GroupTopicKey key : monitored) {
                TopicDescription description = descriptions.get(key.topic());
                if (description == null) {
                    throw new IllegalStateException("Missing topic description for " + key.topic());
                }
                List<TopicPartition> partitions = description.partitions().stream()
                        .map(info -> new TopicPartition(key.topic(), info.partition()))
                        .toList();
                partitionsByKey.put(key, partitions);
                allPartitions.addAll(partitions);
            }

            Map<TopicPartition, OffsetSpec> offsetReq = allPartitions.stream()
                    .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest()));
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> endOffsets =
                    admin.listOffsets(offsetReq).all().get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);

            for (Map.Entry<DibskartMetrics.GroupTopicKey, List<TopicPartition>> entry : partitionsByKey.entrySet()) {
                DibskartMetrics.GroupTopicKey key = entry.getKey();
                Map<TopicPartition, OffsetAndMetadata> committed = admin.listConsumerGroupOffsets(key.group())
                        .partitionsToOffsetAndMetadata()
                        .get(ADMIN_TIMEOUT_SECONDS, TimeUnit.SECONDS);

                long totalLag = 0L;
                for (TopicPartition tp : entry.getValue()) {
                    long end = endOffsets.get(tp).offset();
                    OffsetAndMetadata meta = committed.get(tp);
                    long current = meta != null ? meta.offset() : 0L;
                    totalLag += Math.max(0L, end - current);
                }
                metrics.updateKafkaLag(key.group(), key.topic(), totalLag);
            }
            metrics.markKafkaLagSuccess();
        } catch (Exception ex) {
            if (ex instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            metrics.markKafkaLagUnavailable();
            log.warn("Failed refreshing Kafka consumer lag metrics: {}", ex.getMessage());
        }
    }
}

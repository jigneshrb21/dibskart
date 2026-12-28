package com.dibskart.metrics;

import com.dibskart.outbox.KafkaTopicProperties;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class DibskartMetrics {

    public static final String ORDERS_OUTCOMES = "dibskart.orders.outcomes";
    public static final String PAYMENTS_OUTCOMES = "dibskart.payments.outcomes";
    public static final String REFUNDS_OUTCOMES = "dibskart.refunds.outcomes";
    public static final String FLASHSALE_REJECTIONS = "dibskart.flashsale.rejections";
    public static final String OUTBOX_PENDING_COUNT = "dibskart.outbox.pending.count";
    public static final String OUTBOX_OLDEST_AGE_SECONDS = "dibskart.outbox.oldest.age.seconds";
    public static final String KAFKA_CONSUMER_LAG = "dibskart.kafka.consumer.lag";
    public static final String KAFKA_DLT_MESSAGES = "dibskart.kafka.dlt.messages";
    public static final String CACHE_CATALOG_REQUESTS = "dibskart.cache.catalog.requests";
    public static final String RATE_LIMIT_REJECTIONS = "dibskart.rate.limit.rejections";
    public static final String REDIS_FALLBACKS = "dibskart.redis.fallbacks";
    public static final String NOTIFICATIONS_DELIVERY_FAILURES = "dibskart.notifications.delivery.failures";
    public static final String COLLECTOR_LAST_SUCCESS_TIMESTAMP = "dibskart.metrics.last.success.timestamp.seconds";

    private static final List<String> ORDER_OUTCOMES_LIST = List.of("placed", "confirmed", "cancelled", "expired");
    private static final List<String> PAYMENT_OUTCOMES_LIST = List.of("succeeded", "declined");
    private static final List<String> REFUND_OUTCOMES_LIST = List.of("completed");
    private static final List<String> FLASHSALE_REJECTION_REASONS = List.of("sold_out", "user_limit", "state_conflict");
    private static final List<String> CACHE_TYPES = List.of("list", "detail");
    private static final List<String> CACHE_RESULTS = List.of("hit", "miss");
    private static final List<String> RATE_LIMIT_ENDPOINTS = List.of("register", "login", "checkout");
    private static final List<String> CATALOG_REDIS_OPS = List.of("version_read", "get", "put", "evict");
    private static final List<String> NOTIFICATION_TYPES = List.of(
            "ORDER_CONFIRMED", "ORDER_CANCELLED", "ORDER_EXPIRED", "REFUND_COMPLETED"
    );

    private final Map<String, Counter> orderOutcomeCounters = new ConcurrentHashMap<>();
    private final Map<String, Counter> paymentOutcomeCounters = new ConcurrentHashMap<>();
    private final Map<String, Counter> refundOutcomeCounters = new ConcurrentHashMap<>();
    private final Map<String, Counter> flashSaleRejectionCounters = new ConcurrentHashMap<>();
    private final Map<String, Counter> dltMessageCounters = new ConcurrentHashMap<>();
    private final Map<String, Counter> cacheRequestCounters = new ConcurrentHashMap<>();
    private final Map<String, Counter> rateLimitRejectionCounters = new ConcurrentHashMap<>();
    private final Map<String, Counter> redisFallbackCounters = new ConcurrentHashMap<>();
    private final Map<String, Counter> notificationFailureCounters = new ConcurrentHashMap<>();

    private final AtomicLong outboxPendingCountBits = new AtomicLong(Double.doubleToRawLongBits(Double.NaN));
    private final AtomicLong outboxOldestAgeBits = new AtomicLong(Double.doubleToRawLongBits(Double.NaN));
    private final Map<GroupTopicKey, AtomicLong> kafkaLagBits = new ConcurrentHashMap<>();
    private final Map<String, AtomicLong> collectorLastSuccessBits = new ConcurrentHashMap<>();

    public DibskartMetrics(
            MeterRegistry registry,
            KafkaTopicProperties topicProperties,
            @Value("${spring.kafka.consumer.group-id}") String orderActivityGroupId
    ) {
        // Pre-register every counter and label combination at zero so increase() never misses the first event.
        for (String outcome : ORDER_OUTCOMES_LIST) {
            orderOutcomeCounters.put(outcome,
                    Counter.builder(ORDERS_OUTCOMES)
                            .description("Orders counted after transaction commit by outcome")
                            .tag("outcome", outcome)
                            .register(registry));
        }
        for (String outcome : PAYMENT_OUTCOMES_LIST) {
            paymentOutcomeCounters.put(outcome,
                    Counter.builder(PAYMENTS_OUTCOMES)
                            .description("Payment charge attempts finalized after commit by outcome")
                            .tag("outcome", outcome)
                            .register(registry));
        }
        for (String outcome : REFUND_OUTCOMES_LIST) {
            refundOutcomeCounters.put(outcome,
                    Counter.builder(REFUNDS_OUTCOMES)
                            .description("Refunds finalized after commit by outcome")
                            .tag("outcome", outcome)
                            .register(registry));
        }
        for (String reason : FLASHSALE_REJECTION_REASONS) {
            flashSaleRejectionCounters.put(reason,
                    Counter.builder(FLASHSALE_REJECTIONS)
                            .description("Flash sale checkout rejections by reason")
                            .tag("reason", reason)
                            .register(registry));
        }

        var topics = topicProperties.topics();
        for (String dltTopic : List.of(
                topics.orderEventsDlt(),
                topics.paymentRequestsDlt(),
                topics.paymentResultsDlt(),
                topics.notificationsDlt()
        )) {
            dltMessageCounters.put(dltTopic,
                    Counter.builder(KAFKA_DLT_MESSAGES)
                            .description("Messages published to Kafka dead-letter topics")
                            .tag("topic", dltTopic)
                            .register(registry));
        }

        for (String cache : CACHE_TYPES) {
            for (String result : CACHE_RESULTS) {
                cacheRequestCounters.put(cache + ":" + result,
                        Counter.builder(CACHE_CATALOG_REQUESTS)
                                .description("Catalog Redis cache lookups by cache and result")
                                .tag("cache", cache)
                                .tag("result", result)
                                .register(registry));
            }
        }

        for (String endpoint : RATE_LIMIT_ENDPOINTS) {
            rateLimitRejectionCounters.put(endpoint,
                    Counter.builder(RATE_LIMIT_REJECTIONS)
                            .description("Requests rejected by Redis rate limiting")
                            .tag("endpoint", endpoint)
                            .register(registry));
        }

        for (String op : CATALOG_REDIS_OPS) {
            redisFallbackCounters.put("catalog_cache:" + op,
                    Counter.builder(REDIS_FALLBACKS)
                            .description("Redis errors handled with fallback behavior")
                            .tag("component", "catalog_cache")
                            .tag("operation", op)
                            .register(registry));
        }
        redisFallbackCounters.put("rate_limiter:check",
                Counter.builder(REDIS_FALLBACKS)
                        .description("Redis errors handled with fallback behavior")
                        .tag("component", "rate_limiter")
                        .tag("operation", "check")
                        .register(registry));

        for (String type : NOTIFICATION_TYPES) {
            notificationFailureCounters.put(type,
                    Counter.builder(NOTIFICATIONS_DELIVERY_FAILURES)
                            .description("Notification delivery failures before Kafka retry")
                            .tag("type", type)
                            .register(registry));
        }

        Gauge.builder(OUTBOX_PENDING_COUNT, outboxPendingCountBits, bits -> Double.longBitsToDouble(bits.get()))
                .description("Unpublished rows in outbox_events including claimed and retrying rows")
                .register(registry);
        Gauge.builder(OUTBOX_OLDEST_AGE_SECONDS, outboxOldestAgeBits, bits -> Double.longBitsToDouble(bits.get()))
                .description("Age in seconds of the oldest unpublished row in outbox_events")
                .register(registry);

        var consumer = topicProperties.consumer();
        List<GroupTopicKey> monitoredGroups = List.of(
                new GroupTopicKey(orderActivityGroupId, topics.orderEvents()),
                new GroupTopicKey(consumer.paymentGroupId(), topics.paymentRequests()),
                new GroupTopicKey(consumer.orderSagaGroupId(), topics.paymentResults()),
                new GroupTopicKey(consumer.notificationGroupId(), topics.notifications())
        );
        for (GroupTopicKey key : monitoredGroups) {
            AtomicLong bits = new AtomicLong(Double.doubleToRawLongBits(Double.NaN));
            kafkaLagBits.put(key, bits);
            Gauge.builder(KAFKA_CONSUMER_LAG, bits, val -> Double.longBitsToDouble(val.get()))
                    .description("Total consumer lag across partitions for a Kafka consumer group and topic")
                    .tag("group", key.group())
                    .tag("topic", key.topic())
                    .register(registry);
        }

        for (String collector : List.of("outbox", "kafka_lag")) {
            AtomicLong bits = new AtomicLong(Double.doubleToRawLongBits(0.0));
            collectorLastSuccessBits.put(collector, bits);
            Gauge.builder(COLLECTOR_LAST_SUCCESS_TIMESTAMP, bits, val -> Double.longBitsToDouble(val.get()))
                    .description("Unix timestamp in seconds of the last successful metrics collector poll")
                    .tag("collector", collector)
                    .register(registry);
        }
    }

    public void recordOrderOutcome(String outcome) {
        incrementKnown(orderOutcomeCounters, outcome);
    }

    public void recordPaymentOutcome(String outcome) {
        incrementKnown(paymentOutcomeCounters, outcome);
    }

    public void recordRefundOutcome(String outcome) {
        incrementKnown(refundOutcomeCounters, outcome);
    }

    public void recordFlashSaleRejection(String reason) {
        incrementKnown(flashSaleRejectionCounters, reason);
    }

    public void recordDltMessage(String dltTopic) {
        incrementKnown(dltMessageCounters, dltTopic);
    }

    public void recordCatalogCache(String cache, String result) {
        incrementKnown(cacheRequestCounters, cache + ":" + result);
    }

    public void recordRateLimitRejection(String endpoint) {
        incrementKnown(rateLimitRejectionCounters, endpoint);
    }

    public void recordRedisFallback(String component, String operation) {
        incrementKnown(redisFallbackCounters, component + ":" + operation);
    }

    public void recordNotificationDeliveryFailure(String type) {
        incrementKnown(notificationFailureCounters, type);
    }

    public void updateOutboxMetrics(long pendingCount, double oldestAgeSeconds) {
        outboxPendingCountBits.set(Double.doubleToRawLongBits(pendingCount));
        outboxOldestAgeBits.set(Double.doubleToRawLongBits(Math.max(0.0, oldestAgeSeconds)));
        markCollectorSuccess("outbox");
    }

    public void markOutboxMetricsUnavailable() {
        outboxPendingCountBits.set(Double.doubleToRawLongBits(Double.NaN));
        outboxOldestAgeBits.set(Double.doubleToRawLongBits(Double.NaN));
    }

    public void updateKafkaLag(String group, String topic, long lag) {
        AtomicLong bits = kafkaLagBits.get(new GroupTopicKey(group, topic));
        if (bits != null) {
            bits.set(Double.doubleToRawLongBits(Math.max(0L, lag)));
        }
    }

    public void markKafkaLagSuccess() {
        markCollectorSuccess("kafka_lag");
    }

    public void markKafkaLagUnavailable() {
        for (AtomicLong bits : kafkaLagBits.values()) {
            bits.set(Double.doubleToRawLongBits(Double.NaN));
        }
    }

    private void markCollectorSuccess(String collector) {
        AtomicLong bits = collectorLastSuccessBits.get(collector);
        if (bits != null) {
            bits.set(Double.doubleToRawLongBits(Instant.now().toEpochMilli() / 1000.0));
        }
    }

    private static void incrementKnown(Map<String, Counter> map, String key) {
        Counter counter = map.get(key);
        if (counter != null) {
            counter.increment();
        }
    }

    public List<GroupTopicKey> monitoredKafkaGroups() {
        return List.copyOf(kafkaLagBits.keySet());
    }

    public record GroupTopicKey(String group, String topic) {
    }
}

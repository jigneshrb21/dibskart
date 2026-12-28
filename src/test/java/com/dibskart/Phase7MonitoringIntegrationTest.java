package com.dibskart;

import com.dibskart.auth.AuthResponse;
import com.dibskart.auth.RegisterRequest;
import com.dibskart.common.error.ApiError;
import com.dibskart.flashsale.CreateFlashSaleRequest;
import com.dibskart.flashsale.FlashSaleResponse;
import com.dibskart.metrics.KafkaLagMetricsCollector;
import com.dibskart.metrics.OutboxMetricsCollector;
import com.dibskart.notification.NotificationSender;
import com.dibskart.notification.NotificationType;
import com.dibskart.order.PlaceOrderRequest;
import com.dibskart.payment.PaymentGateway;
import com.dibskart.product.ProductResponse;
import jakarta.persistence.EntityManagerFactory;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.hibernate.SessionFactory;
import org.hibernate.stat.Statistics;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.TestPropertySource;

import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

@AutoConfigureObservability
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@Import(Phase7MonitoringIntegrationTest.RecordingSenderConfig.class)
@TestPropertySource(properties = {
        "dibskart.cache.catalog.enabled=true",
        "dibskart.cache.catalog.ttl-seconds=60",
        "dibskart.rate-limit.enabled=true",
        "dibskart.rate-limit.register.max-requests=2",
        "dibskart.rate-limit.register.window-seconds=120",
        "dibskart.rate-limit.login-ip.max-requests=100",
        "dibskart.rate-limit.login-email.max-requests=100",
        "dibskart.rate-limit.checkout.max-requests=100",
        "dibskart.payment.expiry-poll-interval-ms=100",
        "dibskart.payment.timeout-ms=60000",
        "spring.jpa.properties.hibernate.generate_statistics=true"
})
class Phase7MonitoringIntegrationTest extends AbstractPhase2IntegrationTest {

    private static final Pattern UUID_PATTERN =
            Pattern.compile("[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}");

    @LocalManagementPort
    private int managementPort;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    private OutboxMetricsCollector outboxMetricsCollector;

    @Autowired
    private KafkaLagMetricsCollector kafkaLagMetricsCollector;

    @Autowired
    private EntityManagerFactory entityManagerFactory;

    @Autowired
    private RecordingNotificationSender recordingSender;

    @TestConfiguration
    static class RecordingSenderConfig {

        @Bean
        @Primary
        RecordingNotificationSender phase7RecordingSender() {
            return new RecordingNotificationSender();
        }
    }

    static class RecordingNotificationSender implements NotificationSender {

        private volatile Consumer<NotificationMessage> behavior = msg -> {
        };

        void reset() {
            behavior = msg -> {
            };
        }

        void setBehavior(Consumer<NotificationMessage> behavior) {
            this.behavior = behavior;
        }

        @Override
        public void send(NotificationMessage message) {
            behavior.accept(message);
        }
    }

    @BeforeEach
    void resetRedisAndTriggers() {
        recordingSender.reset();
        jdbcTemplate.execute("DROP TRIGGER IF EXISTS trg_fail_inventory_release_p7 ON inventory");
        jdbcTemplate.execute("DROP FUNCTION IF EXISTS dibskart_fail_inventory_release_p7()");
        redisTemplate.execute((RedisCallback<Void>) connection -> {
            connection.serverCommands().flushDb();
            return null;
        });
    }

    @Test
    void managementPortExposesOnlyHealthAndPrometheusWhilePublicPortHidesActuator() {
        assertThat(managementPort).isNotEqualTo(port);
        String adminToken = loginAsAdmin();

        // Public API port exposes nothing from Actuator (401 unauthenticated, 404 authenticated).
        for (String path : List.of("/actuator/health", "/actuator/prometheus", "/actuator/env")) {
            ResponseEntity<String> unauth = restTemplate.getForEntity(baseUrl() + path, String.class);
            assertThat(unauth.getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);

            ResponseEntity<String> authed = restTemplate.exchange(
                    baseUrl() + path,
                    HttpMethod.GET,
                    new HttpEntity<>(bearerHeaders(adminToken)),
                    String.class
            );
            assertThat(authed.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        }

        // Management port serves GET /actuator/health (without details) and GET /actuator/prometheus.
        String mgmtBase = "http://localhost:" + managementPort;
        ResponseEntity<String> health = restTemplate.getForEntity(mgmtBase + "/actuator/health", String.class);
        assertThat(health.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(health.getBody()).contains("\"status\":\"UP\"");
        assertThat(health.getBody()).doesNotContain("components");

        ResponseEntity<String> healthPost = restTemplate.postForEntity(mgmtBase + "/actuator/health", null, String.class);
        assertThat(healthPost.getStatusCode()).isIn(HttpStatus.UNAUTHORIZED, HttpStatus.FORBIDDEN, HttpStatus.METHOD_NOT_ALLOWED);

        ResponseEntity<String> prom = restTemplate.getForEntity(mgmtBase + "/actuator/prometheus", String.class);
        assertThat(prom.getStatusCode()).isEqualTo(HttpStatus.OK);
        String body = prom.getBody();
        assertThat(body).isNotNull();
        assertThat(body)
                .contains("dibskart_orders_outcomes_total")
                .contains("dibskart_payments_outcomes_total")
                .contains("dibskart_refunds_outcomes_total")
                .contains("dibskart_flashsale_rejections_total")
                .contains("dibskart_outbox_pending_count")
                .contains("dibskart_outbox_oldest_age_seconds")
                .contains("dibskart_kafka_consumer_lag")
                .contains("dibskart_kafka_dlt_messages_total")
                .contains("dibskart_cache_catalog_requests_total")
                .contains("dibskart_rate_limit_rejections_total")
                .contains("dibskart_redis_fallbacks_total")
                .contains("dibskart_notifications_delivery_failures_total")
                .contains("dibskart_metrics_last_success_timestamp_seconds")
                .contains("http_server_requests_seconds_bucket")
                .contains("hikaricp_connections_active")
                .contains("jvm_memory_used_bytes");

        // Unexposed actuator endpoints are blocked/absent on the management port.
        for (String path : List.of("/actuator/env", "/actuator/beans")) {
            ResponseEntity<String> res = restTemplate.getForEntity(mgmtBase + path, String.class);
            assertThat(res.getStatusCode()).isIn(HttpStatus.UNAUTHORIZED, HttpStatus.NOT_FOUND);
        }

        // Verify no raw UUIDs, emails, or order/user IDs appear in custom or HTTP metric lines.
        for (String line : body.split("\n")) {
            if (line.startsWith("dibskart_") || line.startsWith("http_server_requests_seconds_")) {
                assertThat(UUID_PATTERN.matcher(line).find())
                        .withFailMessage("Found raw UUID in metric line: %s", line)
                        .isFalse();
                assertThat(line).doesNotContain("@");
                assertThat(line).doesNotContain("userId=").doesNotContain("orderId=").doesNotContain("email=");
            }
        }
    }

    @Test
    void businessCountersRollbackDuplicateFlashSaleCacheRateLimitNotificationDltAndGauges() throws Exception {
        String mgmtBase = "http://localhost:" + managementPort;
        String adminToken = loginAsAdmin();
        AuthResponse customer = registerAndLoginCustomer("p7-cust@dibskart.test", "StrongPass123!");
        ProductResponse product = createProductAndAddStock("P7-METRICS", 20);

        String before = scrapePrometheus(mgmtBase);
        double placedBefore = readMetric(before, "dibskart_orders_outcomes_total", "outcome=\"placed\"");
        double confirmedBefore = readMetric(before, "dibskart_orders_outcomes_total", "outcome=\"confirmed\"");
        double cancelledBefore = readMetric(before, "dibskart_orders_outcomes_total", "outcome=\"cancelled\"");
        double expiredBefore = readMetric(before, "dibskart_orders_outcomes_total", "outcome=\"expired\"");
        double paySucceededBefore = readMetric(before, "dibskart_payments_outcomes_total", "outcome=\"succeeded\"");
        double payDeclinedBefore = readMetric(before, "dibskart_payments_outcomes_total", "outcome=\"declined\"");
        double refundCompletedBefore = readMetric(before, "dibskart_refunds_outcomes_total", "outcome=\"completed\"");
        double saleSoldOutBefore = readMetric(before, "dibskart_flashsale_rejections_total", "reason=\"sold_out\"");
        double saleUserLimitBefore = readMetric(before, "dibskart_flashsale_rejections_total", "reason=\"user_limit\"");
        double cacheDetailMissBefore = readMetric(before, "dibskart_cache_catalog_requests_total", "cache=\"detail\"", "result=\"miss\"");
        double cacheDetailHitBefore = readMetric(before, "dibskart_cache_catalog_requests_total", "cache=\"detail\"", "result=\"hit\"");
        double rlRegisterBefore = readMetric(before, "dibskart_rate_limit_rejections_total", "endpoint=\"register\"");
        double notifFailBefore = readMetric(before, "dibskart_notifications_delivery_failures_total", "type=\"ORDER_CONFIRMED\"");
        double dltNotifBefore = readMetric(before, "dibskart_kafka_dlt_messages_total", "topic=\"notifications.DLT\"");
        double dltPayResultsBefore = readMetric(before, "dibskart_kafka_dlt_messages_total", "topic=\"payments.results.DLT\"");

        // 1. Confirmed order + duplicate PaymentSucceeded must only count once.
        UUID confirmedOrderId = placeOrder(product.id(), 1, "p7-confirm", customer.accessToken()).getBody().id();
        awaitCondition(Duration.ofSeconds(15), "order confirmed", () ->
                "CONFIRMED".equals(jdbcTemplate.queryForObject(
                        "SELECT status FROM orders WHERE id = ?", String.class, confirmedOrderId))
        );
        String paymentSucceededPayload = jdbcTemplate.queryForObject(
                "SELECT payload FROM outbox_events WHERE aggregate_id = ? AND event_type = 'PaymentSucceeded'",
                String.class, confirmedOrderId
        );
        kafkaTemplate.send("payments.results", confirmedOrderId.toString(), paymentSucceededPayload).get();
        awaitOrderSagaConsumerZeroLag(Duration.ofSeconds(15));

        // 2. Declined order -> cancelled + payment declined.
        fakePaymentGateway.setChargeBehavior(req ->
                new PaymentGateway.ChargeResult(false, null, "DECLINED_TEST")
        );
        UUID cancelledOrderId = placeOrder(product.id(), 1, "p7-cancel", customer.accessToken()).getBody().id();
        awaitCondition(Duration.ofSeconds(15), "order cancelled", () ->
                "CANCELLED".equals(jdbcTemplate.queryForObject(
                        "SELECT status FROM orders WHERE id = ?", String.class, cancelledOrderId))
        );

        // 3. Expired order + late-success refund -> expired + payment succeeded + refund completed.
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        fakePaymentGateway.setChargeBehavior(req -> {
            entered.countDown();
            try {
                release.await(15, TimeUnit.SECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
            return new PaymentGateway.ChargeResult(true, "gw-p7-late-" + req.orderId(), null);
        });
        UUID refundedOrderId;
        try {
            refundedOrderId = placeOrder(product.id(), 1, "p7-refund", customer.accessToken()).getBody().id();
            assertThat(entered.await(10, TimeUnit.SECONDS)).isTrue();
            jdbcTemplate.update(
                    "UPDATE orders SET payment_deadline_at = NOW() - INTERVAL '5 seconds' WHERE id = ?",
                    refundedOrderId
            );
            awaitCondition(Duration.ofSeconds(15), "order expired", () ->
                    "EXPIRED".equals(jdbcTemplate.queryForObject(
                            "SELECT status FROM orders WHERE id = ?", String.class, refundedOrderId))
            );
        } finally {
            release.countDown();
        }
        awaitCondition(Duration.ofSeconds(15), "refund completed", () ->
                Integer.valueOf(1).equals(jdbcTemplate.queryForObject(
                        "SELECT COUNT(*) FROM payment_refunds WHERE order_id = ? AND status = 'REFUNDED'",
                        Integer.class, refundedOrderId))
        );

        // 4. Rolled-back cancel state change must NOT increment orders{outcome="cancelled"}.
        fakePaymentGateway.setChargeBehavior(req ->
                new PaymentGateway.ChargeResult(false, null, "DECLINED_ROLLBACK")
        );
        jdbcTemplate.execute("""
                CREATE OR REPLACE FUNCTION dibskart_fail_inventory_release_p7() RETURNS TRIGGER AS $$
                BEGIN
                    RAISE EXCEPTION 'Simulated rollback during cancel stock release';
                END;
                $$ LANGUAGE plpgsql;
                """);
        jdbcTemplate.execute("""
                CREATE TRIGGER trg_fail_inventory_release_p7
                    BEFORE UPDATE ON inventory
                    FOR EACH ROW
                    WHEN (NEW.available_quantity > OLD.available_quantity)
                    EXECUTE FUNCTION dibskart_fail_inventory_release_p7();
                """);
        try (KafkaConsumer<String, String> dltConsumer =
                     createConsumerAtEnd("p7-rb-dlt-" + UUID.randomUUID(), "payments.results.DLT")) {
            UUID rbOrderId = placeOrder(product.id(), 1, "p7-rollback", customer.accessToken()).getBody().id();
            List<ConsumerRecord<String, String>> records = pollUntilMatchingCount(
                    dltConsumer, Duration.ofSeconds(15), 1, r -> rbOrderId.toString().equals(r.key())
            );
            assertThat(records).hasSize(1);
        } finally {
            jdbcTemplate.execute("DROP TRIGGER IF EXISTS trg_fail_inventory_release_p7 ON inventory");
            jdbcTemplate.execute("DROP FUNCTION IF EXISTS dibskart_fail_inventory_release_p7()");
        }

        // 5. Flash sale rejections: sold_out and user_limit.
        ResponseEntity<FlashSaleResponse> saleRes = restTemplate.exchange(
                baseUrl() + "/api/v1/flash-sales",
                HttpMethod.POST,
                new HttpEntity<>(new CreateFlashSaleRequest(
                        product.id(),
                        1000L,
                        Instant.now().minusSeconds(60),
                        Instant.now().plusSeconds(3600),
                        2,
                        1
                ), bearerHeaders(adminToken)),
                FlashSaleResponse.class
        );
        assertThat(saleRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);

        assertThat(placeOrderExpectingError(product.id(), 2, "p7-fs-limit", customer.accessToken()).getStatusCode())
                .isEqualTo(HttpStatus.CONFLICT);
        assertThat(placeOrderExpectingError(product.id(), 3, "p7-fs-soldout", customer.accessToken()).getStatusCode())
                .isEqualTo(HttpStatus.CONFLICT);

        // 6. Cache miss then hit.
        assertThat(restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products/" + product.id()), String.class).getStatusCode())
                .isEqualTo(HttpStatus.OK);
        assertThat(restTemplate.getForEntity(
                URI.create(baseUrl() + "/api/v1/products/" + product.id()), String.class).getStatusCode())
                .isEqualTo(HttpStatus.OK);

        // 7. Rate limit rejection (register max=2 per 120s; 1 already registered in this test).
        assertThat(restTemplate.postForEntity(
                baseUrl() + "/api/v1/auth/register",
                new RegisterRequest("p7-cust-2@dibskart.test", "StrongPass123!"),
                String.class).getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(restTemplate.postForEntity(
                baseUrl() + "/api/v1/auth/register",
                new RegisterRequest("p7-cust-3@dibskart.test", "StrongPass123!"),
                String.class).getStatusCode()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);

        // 8. Notification delivery failure -> notifications.DLT.
        recordingSender.setBehavior(msg -> {
            if (msg.type() == NotificationType.ORDER_CONFIRMED) {
                throw new IllegalStateException("Simulated notification channel outage");
            }
        });
        fakePaymentGateway.setChargeBehavior(req ->
                new PaymentGateway.ChargeResult(true, "gw-p7-notif-" + req.orderId(), null)
        );
        try (KafkaConsumer<String, String> notifDltConsumer =
                     createConsumerAtEnd("p7-notif-dlt-" + UUID.randomUUID(), "notifications.DLT")) {
            UUID notifFailOrderId = placeOrder(product.id(), 1, "p7-notif-fail", customer.accessToken()).getBody().id();
            List<ConsumerRecord<String, String>> dltRecords = pollUntilMatchingCount(
                    notifDltConsumer, Duration.ofSeconds(15), 1, r -> notifFailOrderId.toString().equals(r.key())
            );
            assertThat(dltRecords).hasSize(1);
        }

        // 9. Outbox gauges include BOTH claimed and retrying unpublished rows, and scrape runs 0 SQL queries.
        UUID claimedRowId = UUID.randomUUID();
        UUID retryingRowId = UUID.randomUUID();
        try {
            jdbcTemplate.update("""
                    INSERT INTO outbox_events (
                        id, aggregate_type, aggregate_id, event_type, payload,
                        status, attempts, next_attempt_at, locked_until, locked_by, created_at
                    ) VALUES (?, 'Order', ?, 'OrderConfirmed', '{}', 'PENDING', 0, NOW(),
                        NOW() + INTERVAL '30 seconds', 'test-worker', NOW() - INTERVAL '45 seconds')
                    """, claimedRowId, UUID.randomUUID());
            jdbcTemplate.update("""
                    INSERT INTO outbox_events (
                        id, aggregate_type, aggregate_id, event_type, payload,
                        status, attempts, next_attempt_at, locked_until, locked_by, created_at
                    ) VALUES (?, 'Order', ?, 'OrderConfirmed', '{}', 'PENDING', 3,
                        NOW() + INTERVAL '60 seconds', NULL, NULL, NOW() - INTERVAL '20 seconds')
                    """, retryingRowId, UUID.randomUUID());

            outboxMetricsCollector.refreshOutboxMetrics();
            kafkaLagMetricsCollector.refreshKafkaLagMetrics();

            String after = scrapePrometheus(mgmtBase);
            double pendingBeforeUnrefreshedInsert = readMetric(after, "dibskart_outbox_pending_count");
            double outboxTsBeforeScrape = readMetric(after,
                    "dibskart_metrics_last_success_timestamp_seconds", "collector=\"outbox\"");
            double kafkaTsBeforeScrape = readMetric(after,
                    "dibskart_metrics_last_success_timestamp_seconds", "collector=\"kafka_lag\"");

            // Insert another unpublished row without refreshing the collector: scraping MUST NOT query PostgreSQL.
            UUID unrefreshedRowId = UUID.randomUUID();
            try {
                jdbcTemplate.update("""
                        INSERT INTO outbox_events (
                            id, aggregate_type, aggregate_id, event_type, payload,
                            status, attempts, next_attempt_at, locked_until, locked_by, created_at
                        ) VALUES (?, 'Order', ?, 'OrderConfirmed', '{}', 'PENDING', 0, NOW(),
                            NULL, NULL, NOW() - INTERVAL '10 seconds')
                        """, unrefreshedRowId, UUID.randomUUID());

                String secondScrape = scrapePrometheus(mgmtBase);
                assertThat(readMetric(secondScrape, "dibskart_outbox_pending_count"))
                        .isEqualTo(pendingBeforeUnrefreshedInsert);
                assertThat(readMetric(secondScrape,
                        "dibskart_metrics_last_success_timestamp_seconds", "collector=\"outbox\""))
                        .isEqualTo(outboxTsBeforeScrape);
                assertThat(readMetric(secondScrape,
                        "dibskart_metrics_last_success_timestamp_seconds", "collector=\"kafka_lag\""))
                        .isEqualTo(kafkaTsBeforeScrape);
            } finally {
                jdbcTemplate.update("DELETE FROM outbox_events WHERE id = ?", unrefreshedRowId);
            }

            assertThat(readMetric(after, "dibskart_orders_outcomes_total", "outcome=\"placed\"") - placedBefore)
                    .isEqualTo(5.0);
            assertThat(readMetric(after, "dibskart_orders_outcomes_total", "outcome=\"confirmed\"") - confirmedBefore)
                    .isEqualTo(2.0);
            assertThat(readMetric(after, "dibskart_orders_outcomes_total", "outcome=\"cancelled\"") - cancelledBefore)
                    .isEqualTo(1.0);
            assertThat(readMetric(after, "dibskart_orders_outcomes_total", "outcome=\"expired\"") - expiredBefore)
                    .isEqualTo(1.0);
            assertThat(readMetric(after, "dibskart_payments_outcomes_total", "outcome=\"succeeded\"") - paySucceededBefore)
                    .isEqualTo(3.0);
            assertThat(readMetric(after, "dibskart_payments_outcomes_total", "outcome=\"declined\"") - payDeclinedBefore)
                    .isEqualTo(2.0);
            assertThat(readMetric(after, "dibskart_refunds_outcomes_total", "outcome=\"completed\"") - refundCompletedBefore)
                    .isEqualTo(1.0);
            assertThat(readMetric(after, "dibskart_flashsale_rejections_total", "reason=\"sold_out\"") - saleSoldOutBefore)
                    .isEqualTo(1.0);
            assertThat(readMetric(after, "dibskart_flashsale_rejections_total", "reason=\"user_limit\"") - saleUserLimitBefore)
                    .isEqualTo(1.0);
            assertThat(readMetric(after, "dibskart_cache_catalog_requests_total", "cache=\"detail\"", "result=\"miss\"") - cacheDetailMissBefore)
                    .isEqualTo(1.0);
            assertThat(readMetric(after, "dibskart_cache_catalog_requests_total", "cache=\"detail\"", "result=\"hit\"") - cacheDetailHitBefore)
                    .isEqualTo(1.0);
            assertThat(readMetric(after, "dibskart_rate_limit_rejections_total", "endpoint=\"register\"") - rlRegisterBefore)
                    .isEqualTo(1.0);
            assertThat(readMetric(after, "dibskart_notifications_delivery_failures_total", "type=\"ORDER_CONFIRMED\"") - notifFailBefore)
                    .isGreaterThanOrEqualTo(4.0);
            assertThat(readMetric(after, "dibskart_kafka_dlt_messages_total", "topic=\"notifications.DLT\"") - dltNotifBefore)
                    .isEqualTo(1.0);
            assertThat(readMetric(after, "dibskart_kafka_dlt_messages_total", "topic=\"payments.results.DLT\"") - dltPayResultsBefore)
                    .isEqualTo(1.0);

            assertThat(readMetric(after, "dibskart_outbox_pending_count")).isGreaterThanOrEqualTo(2.0);
            assertThat(readMetric(after, "dibskart_outbox_oldest_age_seconds")).isGreaterThanOrEqualTo(40.0);
            assertThat(readMetric(after, "dibskart_metrics_last_success_timestamp_seconds", "collector=\"outbox\""))
                    .isGreaterThan(0.0);
            assertThat(readMetric(after, "dibskart_metrics_last_success_timestamp_seconds", "collector=\"kafka_lag\""))
                    .isGreaterThan(0.0);
            assertThat(readMetric(after, "dibskart_kafka_consumer_lag",
                    "group=\"dibskart-order-activity\"", "topic=\"orders.events\""))
                    .isGreaterThanOrEqualTo(0.0);
        } finally {
            jdbcTemplate.update("DELETE FROM outbox_events WHERE id IN (?, ?)", claimedRowId, retryingRowId);
        }
    }

    private String scrapePrometheus(String mgmtBase) {
        ResponseEntity<String> res = restTemplate.getForEntity(mgmtBase + "/actuator/prometheus", String.class);
        assertThat(res.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(res.getBody()).isNotNull();
        return res.getBody();
    }

    private double readMetric(String scrape, String metricName, String... requiredLabels) {
        for (String line : scrape.split("\n")) {
            if (!line.startsWith(metricName)) {
                continue;
            }
            char next = line.length() > metricName.length() ? line.charAt(metricName.length()) : ' ';
            if (next != '{' && next != ' ') {
                continue;
            }
            boolean matches = true;
            for (String label : requiredLabels) {
                if (!line.contains(label)) {
                    matches = false;
                    break;
                }
            }
            if (matches) {
                String[] parts = line.trim().split("\\s+");
                return Double.parseDouble(parts[parts.length - 1]);
            }
        }
        throw new AssertionError("Metric not found: " + metricName + " labels=" + List.of(requiredLabels));
    }

    private ResponseEntity<ApiError> placeOrderExpectingError(UUID productId, int quantity, String key, String token) {
        HttpHeaders headers = bearerHeaders(token);
        headers.set("Idempotency-Key", key);
        return restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(
                        new PlaceOrderRequest(List.of(new PlaceOrderRequest.OrderItemRequest(productId, quantity))),
                        headers
                ),
                ApiError.class
        );
    }

    private HttpHeaders bearerHeaders(String token) {
        HttpHeaders headers = new HttpHeaders();
        headers.setBearerAuth(token);
        headers.setContentType(MediaType.APPLICATION_JSON);
        return headers;
    }
}

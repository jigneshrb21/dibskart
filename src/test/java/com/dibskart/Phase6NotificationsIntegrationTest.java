package com.dibskart;

import com.dibskart.auth.AuthResponse;
import com.dibskart.common.error.ApiError;
import com.dibskart.common.event.OrderConfirmedEvent;
import com.dibskart.common.event.OrderNotificationEvent;
import com.dibskart.notification.NotificationPageResponse;
import com.dibskart.notification.NotificationResponse;
import com.dibskart.notification.NotificationSender;
import com.dibskart.notification.NotificationType;
import com.dibskart.order.OrderResponse;
import com.dibskart.order.OrderStatus;
import com.dibskart.payment.PaymentGateway;
import com.dibskart.product.ProductResponse;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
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
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@Import(Phase6NotificationsIntegrationTest.RecordingSenderConfig.class)
@TestPropertySource(properties = {
        "dibskart.payment.expiry-poll-interval-ms=100",
        "dibskart.payment.timeout-ms=60000"
})
class Phase6NotificationsIntegrationTest extends AbstractPhase2IntegrationTest {

    @Autowired
    private RecordingNotificationSender recordingSender;

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @TestConfiguration
    static class RecordingSenderConfig {

        @Bean
        @Primary
        RecordingNotificationSender recordingNotificationSender() {
            return new RecordingNotificationSender();
        }
    }

    static class RecordingNotificationSender implements NotificationSender {

        private final CopyOnWriteArrayList<NotificationMessage> sentMessages = new CopyOnWriteArrayList<>();
        private final Map<UUID, AtomicInteger> invocationCounts = new ConcurrentHashMap<>();
        private volatile Consumer<NotificationMessage> behavior = msg -> {
        };

        void reset() {
            sentMessages.clear();
            invocationCounts.clear();
            behavior = msg -> {
            };
        }

        void setBehavior(Consumer<NotificationMessage> behavior) {
            this.behavior = behavior;
        }

        int getInvocationCount(UUID eventId) {
            AtomicInteger count = invocationCounts.get(eventId);
            return count == null ? 0 : count.get();
        }

        List<NotificationMessage> getSentMessages() {
            return List.copyOf(sentMessages);
        }

        @Override
        public void send(NotificationMessage message) {
            invocationCounts.computeIfAbsent(message.eventId(), id -> new AtomicInteger()).incrementAndGet();
            behavior.accept(message);
            sentMessages.add(message);
        }
    }

    @BeforeEach
    void resetNotificationTestState() {
        recordingSender.reset();
        jdbcTemplate.execute("DROP TRIGGER IF EXISTS trg_fail_inventory_release_notif ON inventory");
        jdbcTemplate.execute("DROP FUNCTION IF EXISTS dibskart_fail_inventory_release_notif()");
    }

    @Test
    void emitsAndDeliversAllFourNotificationEventsWithoutChangingOrdersEventsTopic() throws Exception {
        AuthResponse customer = registerAndLoginCustomer("notif-all4@dibskart.test", "StrongPass123!");
        ProductResponse product = createProductAndAddStock("P6B-ALL4", 20);

        try (KafkaConsumer<String, String> ordersConsumer =
                     createConsumerAtEnd("notif-orders-check-" + UUID.randomUUID(), "orders.events")) {

            // 1. Confirmed order
            UUID confirmedOrderId = placeOrder(product.id(), 1, "notif-confirm-1", customer.accessToken())
                    .getBody().id();
            awaitCondition(Duration.ofSeconds(15), "confirmed notification delivered", () ->
                    hasNotificationDelivered(confirmedOrderId, NotificationType.ORDER_CONFIRMED)
            );

            // Verify orders.events carries ONLY OrderConfirmed for confirmedOrderId.
            List<ConsumerRecord<String, String>> orderEventRecords = pollUntilMatchingCount(
                    ordersConsumer, Duration.ofSeconds(3), 1, r -> confirmedOrderId.toString().equals(r.key())
            );
            assertThat(orderEventRecords).hasSize(1);
            assertThat(objectMapper.readTree(orderEventRecords.get(0).value()).path("eventType").asText())
                    .isEqualTo(OrderConfirmedEvent.EVENT_TYPE);

            // 2. Declined / cancelled order
            fakePaymentGateway.setChargeBehavior(req ->
                    new PaymentGateway.ChargeResult(false, null, "CARD_DECLINED")
            );
            UUID cancelledOrderId = placeOrder(product.id(), 1, "notif-cancel-1", customer.accessToken())
                    .getBody().id();
            awaitCondition(Duration.ofSeconds(15), "cancelled notification delivered", () ->
                    hasNotificationDelivered(cancelledOrderId, NotificationType.ORDER_CANCELLED)
            );

            // 3. Expired order (before gateway runs: hold charge until deadline moves past NOW())
            CountDownLatch expiryChargeEntered = new CountDownLatch(1);
            CountDownLatch allowExpiryCharge = new CountDownLatch(1);
            fakePaymentGateway.setChargeBehavior(req -> {
                expiryChargeEntered.countDown();
                try {
                    if (!allowExpiryCharge.await(15, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Timed out waiting to fail/allow charge");
                    }
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
                return new PaymentGateway.ChargeResult(false, null, "AFTER_EXPIRY");
            });

            UUID expiredOnlyOrderId;
            try {
                expiredOnlyOrderId = placeOrder(product.id(), 1, "notif-expire-1", customer.accessToken())
                        .getBody().id();
                assertThat(expiryChargeEntered.await(10, TimeUnit.SECONDS)).isTrue();
                jdbcTemplate.update(
                        "UPDATE orders SET payment_deadline_at = NOW() - INTERVAL '5 seconds' WHERE id = ?",
                        expiredOnlyOrderId
                );
                awaitCondition(Duration.ofSeconds(15), "expired notification delivered", () ->
                        hasNotificationDelivered(expiredOnlyOrderId, NotificationType.ORDER_EXPIRED)
                );
            } finally {
                allowExpiryCharge.countDown();
            }

            // 4. Late success after expiry triggers refund -> BOTH ORDER_EXPIRED and REFUND_COMPLETED
            CountDownLatch refundChargeEntered = new CountDownLatch(1);
            CountDownLatch allowRefundCharge = new CountDownLatch(1);
            fakePaymentGateway.setChargeBehavior(req -> {
                refundChargeEntered.countDown();
                try {
                    if (!allowRefundCharge.await(15, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Timed out waiting to complete late charge");
                    }
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
                return new PaymentGateway.ChargeResult(true, "gw-late-" + req.orderId(), null);
            });

            UUID refundedOrderId;
            try {
                refundedOrderId = placeOrder(product.id(), 1, "notif-refund-1", customer.accessToken())
                        .getBody().id();
                assertThat(refundChargeEntered.await(10, TimeUnit.SECONDS)).isTrue();
                jdbcTemplate.update(
                        "UPDATE orders SET payment_deadline_at = NOW() - INTERVAL '5 seconds' WHERE id = ?",
                        refundedOrderId
                );
                awaitCondition(Duration.ofSeconds(15), "refunded order expired before charge returned", () ->
                        "EXPIRED".equals(jdbcTemplate.queryForObject(
                                "SELECT status FROM orders WHERE id = ?", String.class, refundedOrderId))
                );
            } finally {
                allowRefundCharge.countDown();
            }

            awaitCondition(Duration.ofSeconds(15), "both ORDER_EXPIRED and REFUND_COMPLETED delivered", () ->
                    hasNotificationDelivered(refundedOrderId, NotificationType.ORDER_EXPIRED)
                            && hasNotificationDelivered(refundedOrderId, NotificationType.REFUND_COMPLETED)
            );

            ResponseEntity<NotificationPageResponse> pageRes = restTemplate.exchange(
                    baseUrl() + "/api/v1/notifications?page=0&size=20",
                    HttpMethod.GET,
                    new HttpEntity<>(bearerHeaders(customer.accessToken())),
                    NotificationPageResponse.class
            );
            assertThat(pageRes.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat(pageRes.getBody()).isNotNull();
            assertThat(pageRes.getBody().items()).hasSize(5);
            assertThat(pageRes.getBody().items())
                    .extracting(NotificationResponse::type)
                    .containsExactlyInAnyOrder(
                            NotificationType.ORDER_CONFIRMED,
                            NotificationType.ORDER_CANCELLED,
                            NotificationType.ORDER_EXPIRED,
                            NotificationType.ORDER_EXPIRED,
                            NotificationType.REFUND_COMPLETED
                    );
            assertThat(pageRes.getBody().items())
                    .allSatisfy(item -> {
                        assertThat(item.deliveredAt()).isNotNull();
                        assertThat(item.read()).isFalse();
                        assertThat(item.readAt()).isNull();
                    });

            assertThat(recordingSender.getSentMessages()).hasSize(5);
        }
    }

    @Test
    void duplicateNotificationEventStoresSingleRowAndDoesNotResendOnceDelivered() throws Exception {
        AuthResponse customer = registerAndLoginCustomer("notif-dup@dibskart.test", "StrongPass123!");
        ProductResponse product = createProductAndAddStock("P6B-DUP", 5);

        UUID orderId = placeOrder(product.id(), 1, "notif-dup-key", customer.accessToken()).getBody().id();
        awaitCondition(Duration.ofSeconds(15), "initial notification delivered", () ->
                hasNotificationDelivered(orderId, NotificationType.ORDER_CONFIRMED)
        );

        String notificationJson = jdbcTemplate.queryForObject(
                "SELECT payload FROM outbox_events WHERE aggregate_id = ? AND event_type = ?",
                String.class,
                orderId,
                OrderNotificationEvent.EVENT_TYPE
        );
        UUID eventId = UUID.fromString(objectMapper.readTree(notificationJson).path("eventId").asText());
        assertThat(recordingSender.getInvocationCount(eventId)).isEqualTo(1);

        // Redeliver the exact same notification event on the notifications topic.
        kafkaTemplate.send("notifications", orderId.toString(), notificationJson).get();
        kafkaTemplate.send("notifications", orderId.toString(), notificationJson).get();
        awaitConsumerGroupZeroLag("dibskart-notifications", "notifications", Duration.ofSeconds(15));

        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM notifications WHERE order_id = ?",
                Integer.class,
                orderId
        )).isEqualTo(1);
        assertThat(recordingSender.getInvocationCount(eventId)).isEqualTo(1);
    }

    @Test
    void transientDeliveryFailureRetriesSavesOneRowAndSetsDeliveredAtOnRecovery() throws Exception {
        AuthResponse customer = registerAndLoginCustomer("notif-retry@dibskart.test", "StrongPass123!");
        ProductResponse product = createProductAndAddStock("P6B-RETRY", 5);

        AtomicInteger attempts = new AtomicInteger(0);
        recordingSender.setBehavior(msg -> {
            if (attempts.incrementAndGet() == 1) {
                throw new IllegalStateException("Simulated transient delivery error");
            }
        });

        UUID orderId = placeOrder(product.id(), 1, "notif-retry-key", customer.accessToken()).getBody().id();

        awaitCondition(Duration.ofSeconds(15), "notification recovers after transient delivery failure", () ->
                hasNotificationDelivered(orderId, NotificationType.ORDER_CONFIRMED)
        );

        assertThat(attempts.get()).isEqualTo(2);
        assertThat(jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM notifications WHERE order_id = ?",
                Integer.class,
                orderId
        )).isEqualTo(1);
        NotificationResponse response = restTemplate.exchange(
                baseUrl() + "/api/v1/notifications",
                HttpMethod.GET,
                new HttpEntity<>(bearerHeaders(customer.accessToken())),
                NotificationPageResponse.class
        ).getBody().items().get(0);
        assertThat(response.deliveredAt()).isNotNull();
        assertThat(jdbcTemplate.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, orderId))
                .isEqualTo("CONFIRMED");
        assertThat(jdbcTemplate.queryForObject("SELECT status FROM payments WHERE order_id = ?", String.class, orderId))
                .isEqualTo("SUCCEEDED");
        assertThat(jdbcTemplate.queryForObject("SELECT available_quantity FROM inventory WHERE product_id = ?", Integer.class, product.id()))
                .isEqualTo(4);
    }

    @Test
    void permanentDeliveryFailureRoutesToDltLeavesOrderAndStockUnchangedAndKeepsUndeliveredRowInApi() throws Exception {
        AuthResponse customer = registerAndLoginCustomer("notif-dlt@dibskart.test", "StrongPass123!");
        ProductResponse product = createProductAndAddStock("P6B-DLT", 5);

        recordingSender.setBehavior(msg -> {
            throw new IllegalStateException("Simulated permanent mail failure");
        });

        try (KafkaConsumer<String, String> dltConsumer =
                     createConsumerAtEnd("notif-dlt-verifier-" + UUID.randomUUID(), "notifications.DLT")) {

            UUID orderId = placeOrder(product.id(), 2, "notif-dlt-key", customer.accessToken()).getBody().id();

            List<ConsumerRecord<String, String>> dltRecords = pollUntilMatchingCount(
                    dltConsumer, Duration.ofSeconds(15), 1, r -> orderId.toString().equals(r.key())
            );
            assertThat(dltRecords).hasSize(1);
            String eventIdText = objectMapper.readTree(dltRecords.get(0).value()).path("eventId").asText();
            assertThat(recordingSender.getInvocationCount(UUID.fromString(eventIdText))).isEqualTo(4);

            // Row was saved first (ON CONFLICT DO NOTHING) and stays visible in the API with deliveredAt = null.
            assertThat(jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM notifications WHERE order_id = ? AND delivered_at IS NULL",
                    Integer.class,
                    orderId
            )).isEqualTo(1);

            ResponseEntity<NotificationPageResponse> apiRes = restTemplate.exchange(
                    baseUrl() + "/api/v1/notifications",
                    HttpMethod.GET,
                    new HttpEntity<>(bearerHeaders(customer.accessToken())),
                    NotificationPageResponse.class
            );
            assertThat(apiRes.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat(apiRes.getBody().items()).hasSize(1);
            NotificationResponse undelivered = apiRes.getBody().items().get(0);
            assertThat(undelivered.orderId()).isEqualTo(orderId);
            assertThat(undelivered.type()).isEqualTo(NotificationType.ORDER_CONFIRMED);
            assertThat(undelivered.deliveredAt()).isNull();

            // Order, payment, and inventory are completely unaffected.
            assertThat(jdbcTemplate.queryForObject("SELECT status FROM orders WHERE id = ?", String.class, orderId))
                    .isEqualTo("CONFIRMED");
            assertThat(jdbcTemplate.queryForObject("SELECT status FROM payments WHERE order_id = ?", String.class, orderId))
                    .isEqualTo("SUCCEEDED");
            assertThat(jdbcTemplate.queryForObject("SELECT available_quantity FROM inventory WHERE product_id = ?", Integer.class, product.id()))
                    .isEqualTo(3);
        }
    }

    @Test
    void apiEnforcesOwnershipNewestFirstPaginationBoundsAndMarkAsRead() throws Exception {
        AuthResponse alice = registerAndLoginCustomer("notif-alice@dibskart.test", "StrongPass123!");
        AuthResponse bob = registerAndLoginCustomer("notif-bob@dibskart.test", "StrongPass123!");
        ProductResponse product = createProductAndAddStock("P6B-API", 20);

        // Unauthenticated calls return 401.
        assertThat(restTemplate.getForEntity(baseUrl() + "/api/v1/notifications", ApiError.class).getStatusCode())
                .isEqualTo(HttpStatus.UNAUTHORIZED);
        assertThat(restTemplate.postForEntity(
                baseUrl() + "/api/v1/notifications/" + UUID.randomUUID() + "/read", null, ApiError.class
        ).getStatusCode()).isEqualTo(HttpStatus.UNAUTHORIZED);

        UUID bobOrderId = placeOrder(product.id(), 1, "notif-bob-1", bob.accessToken()).getBody().id();
        UUID a1 = placeOrder(product.id(), 1, "notif-a-1", alice.accessToken()).getBody().id();
        awaitCondition(Duration.ofSeconds(15), "alice notif 1 delivered", () ->
                hasNotificationDelivered(a1, NotificationType.ORDER_CONFIRMED)
        );
        UUID a2 = placeOrder(product.id(), 1, "notif-a-2", alice.accessToken()).getBody().id();
        awaitCondition(Duration.ofSeconds(15), "alice notif 2 delivered", () ->
                hasNotificationDelivered(a2, NotificationType.ORDER_CONFIRMED)
        );
        UUID a3 = placeOrder(product.id(), 1, "notif-a-3", alice.accessToken()).getBody().id();
        awaitCondition(Duration.ofSeconds(15), "bob & alice notifs delivered", () ->
                hasNotificationDelivered(bobOrderId, NotificationType.ORDER_CONFIRMED)
                        && hasNotificationDelivered(a3, NotificationType.ORDER_CONFIRMED)
        );

        ResponseEntity<NotificationPageResponse> alicePage = restTemplate.exchange(
                baseUrl() + "/api/v1/notifications?page=0&size=2",
                HttpMethod.GET,
                new HttpEntity<>(bearerHeaders(alice.accessToken())),
                NotificationPageResponse.class
        );
        assertThat(alicePage.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(alicePage.getBody()).isNotNull();
        assertThat(alicePage.getBody().totalElements()).isEqualTo(3);
        assertThat(alicePage.getBody().totalPages()).isEqualTo(2);
        assertThat(alicePage.getBody().hasNext()).isTrue();
        assertThat(alicePage.getBody().hasPrevious()).isFalse();
        assertThat(alicePage.getBody().items())
                .extracting(NotificationResponse::orderId)
                .containsExactly(a3, a2);

        ResponseEntity<NotificationPageResponse> alicePage2 = restTemplate.exchange(
                baseUrl() + "/api/v1/notifications?page=1&size=2",
                HttpMethod.GET,
                new HttpEntity<>(bearerHeaders(alice.accessToken())),
                NotificationPageResponse.class
        );
        assertThat(alicePage2.getBody().items()).extracting(NotificationResponse::orderId).containsExactly(a1);
        assertThat(alicePage2.getBody().hasNext()).isFalse();
        assertThat(alicePage2.getBody().hasPrevious()).isTrue();

        // Bob cannot mark Alice's notification as read -> 404.
        UUID aliceNotifId = alicePage.getBody().items().get(0).id();
        ResponseEntity<ApiError> bobReadAlice = restTemplate.exchange(
                baseUrl() + "/api/v1/notifications/" + aliceNotifId + "/read",
                HttpMethod.POST,
                new HttpEntity<>(bearerHeaders(bob.accessToken())),
                ApiError.class
        );
        assertThat(bobReadAlice.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(bobReadAlice.getBody().code()).isEqualTo("NOTIFICATION_NOT_FOUND");

        // Unknown notification ID returns 404.
        assertThat(restTemplate.exchange(
                baseUrl() + "/api/v1/notifications/" + UUID.randomUUID() + "/read",
                HttpMethod.POST,
                new HttpEntity<>(bearerHeaders(alice.accessToken())),
                ApiError.class
        ).getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);

        // Alice marks her notification read cleanly and repeat read preserves readAt.
        ResponseEntity<NotificationResponse> markedRead = restTemplate.exchange(
                baseUrl() + "/api/v1/notifications/" + aliceNotifId + "/read",
                HttpMethod.POST,
                new HttpEntity<>(bearerHeaders(alice.accessToken())),
                NotificationResponse.class
        );
        assertThat(markedRead.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(markedRead.getBody().read()).isTrue();
        assertThat(markedRead.getBody().readAt()).isNotNull();

        ResponseEntity<NotificationResponse> markedReadAgain = restTemplate.exchange(
                baseUrl() + "/api/v1/notifications/" + aliceNotifId + "/read",
                HttpMethod.POST,
                new HttpEntity<>(bearerHeaders(alice.accessToken())),
                NotificationResponse.class
        );
        assertThat(markedReadAgain.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(markedReadAgain.getBody().readAt()).isEqualTo(markedRead.getBody().readAt());

        // Pagination bounds validation -> 400.
        for (String badQuery : List.of(
                "/api/v1/notifications?page=-1&size=20",
                "/api/v1/notifications?page=0&size=0",
                "/api/v1/notifications?page=0&size=101",
                "/api/v1/notifications?page=501&size=20",
                "/api/v1/notifications?page=2147483647&size=20"
        )) {
            ResponseEntity<ApiError> badRes = restTemplate.exchange(
                    URI.create(baseUrl() + badQuery),
                    HttpMethod.GET,
                    new HttpEntity<>(bearerHeaders(alice.accessToken())),
                    ApiError.class
            );
            assertThat(badRes.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
            assertThat(badRes.getBody().code()).isEqualTo("INVALID_NOTIFICATION_QUERY");
        }
    }

    @Test
    void ownerlessOrdersEmitZeroNotificationsAndNeverBreakMixedBatchExpiryOrRefunds() throws Exception {
        AuthResponse customer = registerAndLoginCustomer("notif-mixed@dibskart.test", "StrongPass123!");
        ProductResponse product = createProductAndAddStock("P6B-NULLUSER", 20);

        // 1. Ownerless confirmed order (set user_id=NULL while charge is paused)
        CountDownLatch confirmEntered = new CountDownLatch(1);
        CountDownLatch allowConfirm = new CountDownLatch(1);
        fakePaymentGateway.setChargeBehavior(req -> {
            confirmEntered.countDown();
            try {
                allowConfirm.await(15, TimeUnit.SECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
            return new PaymentGateway.ChargeResult(true, "gw-ownerless-confirm", null);
        });
        UUID ownerlessConfirmedId;
        try {
            ownerlessConfirmedId = placeOrder(product.id(), 1, "ownerless-confirm", customer.accessToken())
                    .getBody().id();
            assertThat(confirmEntered.await(10, TimeUnit.SECONDS)).isTrue();
            jdbcTemplate.update("UPDATE orders SET user_id = NULL WHERE id = ?", ownerlessConfirmedId);
        } finally {
            allowConfirm.countDown();
        }
        awaitCondition(Duration.ofSeconds(15), "ownerless order confirmed", () ->
                "CONFIRMED".equals(jdbcTemplate.queryForObject(
                        "SELECT status FROM orders WHERE id = ?", String.class, ownerlessConfirmedId))
        );

        // 2. Ownerless cancelled order
        CountDownLatch declineEntered = new CountDownLatch(1);
        CountDownLatch allowDecline = new CountDownLatch(1);
        fakePaymentGateway.setChargeBehavior(req -> {
            declineEntered.countDown();
            try {
                allowDecline.await(15, TimeUnit.SECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
            return new PaymentGateway.ChargeResult(false, null, "DECLINED");
        });
        UUID ownerlessCancelledId;
        try {
            ownerlessCancelledId = placeOrder(product.id(), 1, "ownerless-cancel", customer.accessToken())
                    .getBody().id();
            assertThat(declineEntered.await(10, TimeUnit.SECONDS)).isTrue();
            jdbcTemplate.update("UPDATE orders SET user_id = NULL WHERE id = ?", ownerlessCancelledId);
        } finally {
            allowDecline.countDown();
        }
        awaitCondition(Duration.ofSeconds(15), "ownerless order cancelled", () ->
                "CANCELLED".equals(jdbcTemplate.queryForObject(
                        "SELECT status FROM orders WHERE id = ?", String.class, ownerlessCancelledId))
        );

        // 3. Mixed expiry batch: 1 ownerless + 1 owned order + late-success refund on ownerless order.
        // Hold ONLY the first order's gateway charge (single payment consumer thread), while placing
        // a second owned order so both sit in PENDING_PAYMENT when their deadlines expire together.
        CountDownLatch ownerlessChargeEntered = new CountDownLatch(1);
        CountDownLatch allowBatchCharge = new CountDownLatch(1);
        fakePaymentGateway.setChargeBehavior(req -> {
            ownerlessChargeEntered.countDown();
            try {
                allowBatchCharge.await(15, TimeUnit.SECONDS);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
            }
            return new PaymentGateway.ChargeResult(true, "gw-late-" + req.orderId(), null);
        });
        UUID ownerlessExpiredRefundId;
        UUID ownedExpiredRefundId;
        try {
            ownerlessExpiredRefundId = placeOrder(product.id(), 1, "ownerless-exp", customer.accessToken())
                    .getBody().id();
            assertThat(ownerlessChargeEntered.await(10, TimeUnit.SECONDS)).isTrue();
            ownedExpiredRefundId = placeOrder(product.id(), 1, "owned-exp", customer.accessToken())
                    .getBody().id();
            jdbcTemplate.update("UPDATE orders SET user_id = NULL WHERE id = ?", ownerlessExpiredRefundId);
            jdbcTemplate.update(
                    "UPDATE orders SET payment_deadline_at = NOW() - INTERVAL '5 seconds' WHERE id IN (?, ?)",
                    ownerlessExpiredRefundId,
                    ownedExpiredRefundId
            );
            awaitCondition(Duration.ofSeconds(15), "mixed batch orders expired", () ->
                    "EXPIRED".equals(jdbcTemplate.queryForObject(
                            "SELECT status FROM orders WHERE id = ?", String.class, ownerlessExpiredRefundId))
                            && "EXPIRED".equals(jdbcTemplate.queryForObject(
                            "SELECT status FROM orders WHERE id = ?", String.class, ownedExpiredRefundId))
            );
        } finally {
            allowBatchCharge.countDown();
        }

        awaitCondition(Duration.ofSeconds(15), "ownerless refund completed and owned ORDER_EXPIRED delivered", () -> {
            Integer refundedCount = jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM payment_refunds WHERE order_id = ? AND status = 'REFUNDED'",
                    Integer.class,
                    ownerlessExpiredRefundId
            );
            return refundedCount != null && refundedCount == 1
                    && hasNotificationDelivered(ownedExpiredRefundId, NotificationType.ORDER_EXPIRED);
        });

        for (UUID ownerlessId : List.of(ownerlessConfirmedId, ownerlessCancelledId, ownerlessExpiredRefundId)) {
            assertThat(jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = ? AND event_type = ?",
                    Integer.class,
                    ownerlessId,
                    OrderNotificationEvent.EVENT_TYPE
            )).isZero();
            assertThat(jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM notifications WHERE order_id = ?",
                    Integer.class,
                    ownerlessId
            )).isZero();
        }
        assertThat(jdbcTemplate.queryForObject("SELECT available_quantity FROM inventory WHERE product_id = ?", Integer.class, product.id()))
                .isEqualTo(19);
    }

    @Test
    void rolledBackStateChangeLeavesNoNotificationEventInOutbox() throws Exception {
        AuthResponse customer = registerAndLoginCustomer("notif-rb@dibskart.test", "StrongPass123!");
        ProductResponse product = createProductAndAddStock("P6B-RB", 5);

        fakePaymentGateway.setChargeBehavior(req ->
                new PaymentGateway.ChargeResult(false, null, "DECLINED_ROLLBACK_TEST")
        );

        jdbcTemplate.execute("""
                CREATE OR REPLACE FUNCTION dibskart_fail_inventory_release_notif() RETURNS TRIGGER AS $$
                BEGIN
                    RAISE EXCEPTION 'Simulated DB failure during cancel stock release';
                END;
                $$ LANGUAGE plpgsql;
                """);
        jdbcTemplate.execute("""
                CREATE TRIGGER trg_fail_inventory_release_notif
                    BEFORE UPDATE ON inventory
                    FOR EACH ROW
                    WHEN (NEW.available_quantity > OLD.available_quantity)
                    EXECUTE FUNCTION dibskart_fail_inventory_release_notif();
                """);

        UUID orderId;
        try (KafkaConsumer<String, String> dltConsumer =
                     createConsumerAtEnd("notif-rb-dlt-" + UUID.randomUUID(), "payments.results.DLT")) {
            orderId = placeOrder(product.id(), 1, "notif-rb-key", customer.accessToken()).getBody().id();

            List<ConsumerRecord<String, String>> dltRecords = pollUntilMatchingCount(
                    dltConsumer, Duration.ofSeconds(15), 1, r -> orderId.toString().equals(r.key())
            );
            assertThat(dltRecords).hasSize(1);

            // Because cancel transaction rolled back at inventory release, status stayed PENDING_PAYMENT
            // and NO OrderNotificationRequested row was written to outbox_events.
            assertThat(jdbcTemplate.queryForObject(
                    "SELECT status FROM orders WHERE id = ?",
                    String.class,
                    orderId
            )).isEqualTo(OrderStatus.PENDING_PAYMENT.name());
            assertThat(jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM outbox_events WHERE aggregate_id = ? AND event_type = ?",
                    Integer.class,
                    orderId,
                    OrderNotificationEvent.EVENT_TYPE
            )).isZero();
            assertThat(jdbcTemplate.queryForObject(
                    "SELECT COUNT(*) FROM notifications WHERE order_id = ?",
                    Integer.class,
                    orderId
            )).isZero();
        } finally {
            jdbcTemplate.execute("DROP TRIGGER IF EXISTS trg_fail_inventory_release_notif ON inventory");
            jdbcTemplate.execute("DROP FUNCTION IF EXISTS dibskart_fail_inventory_release_notif()");
        }
    }

    private HttpHeaders bearerHeaders(String token) {
        HttpHeaders headers = new HttpHeaders();
        headers.setBearerAuth(token);
        headers.setContentType(MediaType.APPLICATION_JSON);
        return headers;
    }

    private boolean hasNotificationDelivered(UUID orderId, NotificationType type) {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM notifications WHERE order_id = ? AND type = ? AND delivered_at IS NOT NULL",
                Integer.class,
                orderId,
                type.name()
        );
        return count != null && count == 1;
    }

    private void awaitConsumerGroupZeroLag(String groupId, String topic, Duration timeout) throws Exception {
        try (AdminClient admin = AdminClient.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()
        ))) {
            List<PartitionInfo> partitionInfos = kafkaTemplate.partitionsFor(topic);
            List<TopicPartition> partitions = partitionInfos.stream()
                    .map(p -> new TopicPartition(topic, p.partition()))
                    .toList();
            awaitCondition(timeout, "consumer group " + groupId + " has zero lag", () -> {
                try {
                    Map<TopicPartition, OffsetSpec> offsetReq = partitions.stream()
                            .collect(java.util.stream.Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest()));
                    var latest = admin.listOffsets(offsetReq).all().get(10, TimeUnit.SECONDS);
                    var committed = admin.listConsumerGroupOffsets(groupId)
                            .partitionsToOffsetAndMetadata()
                            .get(10, TimeUnit.SECONDS);
                    for (TopicPartition tp : partitions) {
                        long end = latest.get(tp).offset();
                        OffsetAndMetadata meta = committed.get(tp);
                        long cur = meta == null ? 0L : meta.offset();
                        if (cur < end) {
                            return false;
                        }
                    }
                    return true;
                } catch (Exception ex) {
                    return false;
                }
            });
        }
    }
}

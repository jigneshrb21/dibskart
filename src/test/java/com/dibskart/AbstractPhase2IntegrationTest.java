package com.dibskart;

import com.dibskart.auth.AdminBootstrapService;
import com.dibskart.auth.AuthResponse;
import com.dibskart.auth.LoginRequest;
import com.dibskart.auth.RegisterRequest;
import com.dibskart.auth.UserResponse;
import com.dibskart.inventory.AddStockRequest;
import com.dibskart.inventory.StockResponse;
import com.dibskart.order.OrderResponse;
import com.dibskart.order.PlaceOrderRequest;
import com.dibskart.outbox.KafkaTopicProperties;
import com.dibskart.payment.FakePaymentGateway;
import com.dibskart.product.CreateProductRequest;
import com.dibskart.product.ProductResponse;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestInstance;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.TestPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@TestPropertySource(properties = {
        "dibskart.cache.catalog.enabled=false",
        "dibskart.rate-limit.enabled=false",
        "management.server.port=0",
        "dibskart.metrics.schedulers-enabled=false"
})
public abstract class AbstractPhase2IntegrationTest {

    static final DockerImageName POSTGRES_IMAGE = DockerImageName.parse("postgres:16.6-alpine");
    static final DockerImageName KAFKA_IMAGE = DockerImageName.parse("apache/kafka:3.8.1");
    static final DockerImageName REDIS_IMAGE = DockerImageName.parse("redis:7.4-alpine");

    protected static final String TEST_JWT_SECRET = "dibskart-test-jwt-secret-key-at-least-32-bytes!";
    protected static final String TEST_ADMIN_EMAIL = "admin@dibskart.test";
    protected static final String TEST_ADMIN_PASSWORD = "AdminTestPassword123!";
    private static final String DEFAULT_CUSTOMER_EMAIL = "customer@dibskart.test";
    private static final String DEFAULT_CUSTOMER_PASSWORD = "CustomerPassword123!";

    protected static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>(POSTGRES_IMAGE)
            .withDatabaseName("dibskart_test")
            .withUsername("dibskart_test")
            .withPassword("dibskart_test");

    protected static final KafkaContainer KAFKA = new KafkaContainer(KAFKA_IMAGE);

    protected static final GenericContainer<?> REDIS = new GenericContainer<>(REDIS_IMAGE)
            .withExposedPorts(6379);

    static {
        POSTGRES.start();
        KAFKA.start();
        REDIS.start();
    }

    @DynamicPropertySource
    static void configureContainers(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        registry.add("dibskart.outbox.poll-interval-ms", () -> "200");
        registry.add("dibskart.outbox.retry-initial-backoff-ms", () -> "400");
        registry.add("dibskart.outbox.retry-max-backoff-ms", () -> "1500");
        registry.add("dibskart.kafka.consumer.retry.initial-interval-ms", () -> "500");
        registry.add("dibskart.kafka.consumer.retry.multiplier", () -> "2.0");
        registry.add("dibskart.kafka.consumer.retry.max-interval-ms", () -> "2000");
        registry.add("dibskart.kafka.consumer.retry.max-retries", () -> "3");
        registry.add("dibskart.security.jwt.secret", () -> TEST_JWT_SECRET);
        registry.add("dibskart.security.bootstrap-admin.email", () -> TEST_ADMIN_EMAIL);
        registry.add("dibskart.security.bootstrap-admin.password", () -> TEST_ADMIN_PASSWORD);
    }

    @LocalServerPort
    protected int port;

    @Autowired
    protected JdbcTemplate jdbcTemplate;

    @Autowired
    protected ObjectMapper objectMapper;

    @Autowired
    protected TestRestTemplate restTemplate;

    @Autowired
    protected FakePaymentGateway fakePaymentGateway;

    @Autowired
    protected AdminBootstrapService adminBootstrapService;

    @Autowired
    private KafkaTopicProperties topicProperties;

    @Value("${spring.kafka.consumer.group-id}")
    private String orderActivityGroupId;

    private volatile String cachedDefaultCustomerToken;

    @AfterAll
    void awaitOutboxAndConsumersDrainedBeforeClosing() throws Exception {
        Map<String, String> groupToTopic = Map.of(
                orderActivityGroupId, topicProperties.topics().orderEvents(),
                topicProperties.consumer().paymentGroupId(), topicProperties.topics().paymentRequests(),
                topicProperties.consumer().orderSagaGroupId(), topicProperties.topics().paymentResults(),
                topicProperties.consumer().notificationGroupId(), topicProperties.topics().notifications()
        );
        awaitConsumersDrained(
                groupToTopic,
                Duration.ofSeconds(30),
                "no pending outbox rows and zero lag for all app consumer groups",
                true
        );
    }

    protected void awaitOrderSagaConsumerZeroLag(Duration timeout) throws Exception {
        awaitConsumersDrained(
                Map.of(topicProperties.consumer().orderSagaGroupId(), topicProperties.topics().paymentResults()),
                timeout,
                "order saga consumer group has zero lag",
                false
        );
    }

    private void awaitConsumersDrained(
            Map<String, String> groupToTopic,
            Duration timeout,
            String description,
            boolean requireOutboxEmpty
    ) throws Exception {
        try (AdminClient admin = AdminClient.create(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()
        ))) {
            List<String> topics = List.copyOf(groupToTopic.values());
            Map<String, TopicDescription> descriptions = admin.describeTopics(topics)
                    .allTopicNames()
                    .get(10, TimeUnit.SECONDS);

            Map<String, List<TopicPartition>> groupPartitions = new LinkedHashMap<>();
            List<TopicPartition> allPartitions = new ArrayList<>();
            for (Map.Entry<String, String> entry : groupToTopic.entrySet()) {
                TopicDescription descriptionObj = descriptions.get(entry.getValue());
                assertThat(descriptionObj)
                        .withFailMessage("Missing Kafka topic description for %s", entry.getValue())
                        .isNotNull();
                List<TopicPartition> partitions = descriptionObj.partitions().stream()
                        .map(info -> new TopicPartition(entry.getValue(), info.partition()))
                        .toList();
                groupPartitions.put(entry.getKey(), partitions);
                allPartitions.addAll(partitions);
            }

            awaitCondition(
                    timeout,
                    description,
                    () -> isOutboxAndKafkaDrained(admin, groupPartitions, allPartitions, requireOutboxEmpty)
            );
        }
    }

    private boolean isOutboxAndKafkaDrained(
            AdminClient admin,
            Map<String, List<TopicPartition>> groupPartitions,
            List<TopicPartition> allPartitions,
            boolean requireOutboxEmpty
    ) {
        try {
            if (requireOutboxEmpty && hasPendingOutboxRows()) {
                return false;
            }
            Map<TopicPartition, Long> endOffsets = fetchLatestOffsets(admin, allPartitions);
            if (!allGroupsAtZeroLag(admin, groupPartitions, endOffsets)) {
                return false;
            }
            if (requireOutboxEmpty && hasPendingOutboxRows()) {
                return false;
            }
            Map<TopicPartition, Long> confirmedEndOffsets = fetchLatestOffsets(admin, allPartitions);
            return endOffsets.equals(confirmedEndOffsets)
                    && allGroupsAtZeroLag(admin, groupPartitions, confirmedEndOffsets);
        } catch (ExecutionException ex) {
            if (ex.getCause() instanceof RetriableException) {
                return false;
            }
            throw new AssertionError("Failed while checking Kafka consumer lag", ex);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new AssertionError("Interrupted while checking Kafka consumer lag", ex);
        } catch (Exception ex) {
            throw new AssertionError("Failed while checking Kafka consumer lag and outbox state", ex);
        }
    }

    private boolean hasPendingOutboxRows() {
        Integer pending = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM outbox_events WHERE status = 'PENDING'",
                Integer.class
        );
        return pending == null || pending > 0;
    }

    private Map<TopicPartition, Long> fetchLatestOffsets(AdminClient admin, List<TopicPartition> partitions)
            throws Exception {
        Map<TopicPartition, OffsetSpec> offsetRequest = partitions.stream()
                .collect(Collectors.toMap(tp -> tp, tp -> OffsetSpec.latest()));
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> latestOffsets =
                admin.listOffsets(offsetRequest).all().get(10, TimeUnit.SECONDS);
        Map<TopicPartition, Long> result = new HashMap<>();
        for (TopicPartition partition : partitions) {
            result.put(partition, latestOffsets.get(partition).offset());
        }
        return result;
    }

    private boolean allGroupsAtZeroLag(
            AdminClient admin,
            Map<String, List<TopicPartition>> groupPartitions,
            Map<TopicPartition, Long> endOffsets
    ) throws Exception {
        for (Map.Entry<String, List<TopicPartition>> entry : groupPartitions.entrySet()) {
            Map<TopicPartition, OffsetAndMetadata> committed = admin.listConsumerGroupOffsets(entry.getKey())
                    .partitionsToOffsetAndMetadata()
                    .get(10, TimeUnit.SECONDS);
            for (TopicPartition partition : entry.getValue()) {
                long endOffset = endOffsets.getOrDefault(partition, 0L);
                OffsetAndMetadata metadata = committed.get(partition);
                long committedOffset = metadata != null ? metadata.offset() : 0L;
                if (committedOffset < endOffset) {
                    return false;
                }
            }
        }
        return true;
    }

    @BeforeEach
    void cleanDatabase() {
        fakePaymentGateway.reset();
        cachedDefaultCustomerToken = null;
        jdbcTemplate.execute(
                "TRUNCATE TABLE notifications, order_activity_items, cart_items, carts, order_items, flash_sale_user_purchases, flash_sales, payment_refunds, payments, saga_processed_events, order_activity, outbox_events, orders, inventory, products, users CASCADE"
        );
        adminBootstrapService.ensureBootstrapAdmin();
    }

    protected String baseUrl() {
        return "http://localhost:" + port;
    }

    protected AuthResponse login(String email, String password) {
        ResponseEntity<AuthResponse> response = restTemplate.postForEntity(
                baseUrl() + "/api/v1/auth/login",
                new LoginRequest(email, password),
                AuthResponse.class
        );
        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(response.getBody()).isNotNull();
        return response.getBody();
    }

    protected String loginAsAdmin() {
        return login(TEST_ADMIN_EMAIL, TEST_ADMIN_PASSWORD).accessToken();
    }

    protected AuthResponse registerAndLoginCustomer(String email, String password) {
        ResponseEntity<UserResponse> registerRes = restTemplate.postForEntity(
                baseUrl() + "/api/v1/auth/register",
                new RegisterRequest(email, password),
                UserResponse.class
        );
        assertThat(registerRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        return login(email, password);
    }

    protected synchronized String getOrCreateDefaultCustomerToken() {
        if (cachedDefaultCustomerToken == null) {
            cachedDefaultCustomerToken = registerAndLoginCustomer(
                    DEFAULT_CUSTOMER_EMAIL,
                    DEFAULT_CUSTOMER_PASSWORD
            ).accessToken();
        }
        return cachedDefaultCustomerToken;
    }

    protected ProductResponse createProductAndAddStock(String sku, int stock) {
        String adminToken = loginAsAdmin();
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.setBearerAuth(adminToken);

        ResponseEntity<ProductResponse> prodRes = restTemplate.exchange(
                baseUrl() + "/api/v1/products",
                HttpMethod.POST,
                new HttpEntity<>(new CreateProductRequest(sku, "Product " + sku, "Flash item", 2500L, "USD"), headers),
                ProductResponse.class
        );
        assertThat(prodRes.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        ProductResponse product = prodRes.getBody();
        assertThat(product).isNotNull();

        ResponseEntity<StockResponse> stockRes = restTemplate.exchange(
                baseUrl() + "/api/v1/inventory/" + product.id() + "/stock",
                HttpMethod.POST,
                new HttpEntity<>(new AddStockRequest(stock), headers),
                StockResponse.class
        );
        assertThat(stockRes.getStatusCode()).isEqualTo(HttpStatus.OK);
        return product;
    }

    protected ResponseEntity<OrderResponse> placeOrder(UUID productId, int quantity, String idempotencyKey) {
        return placeOrder(productId, quantity, idempotencyKey, getOrCreateDefaultCustomerToken());
    }

    protected ResponseEntity<OrderResponse> placeOrder(
            UUID productId,
            int quantity,
            String idempotencyKey,
            String bearerToken
    ) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.setBearerAuth(bearerToken);
        headers.set("Idempotency-Key", idempotencyKey);
        return restTemplate.exchange(
                baseUrl() + "/api/v1/orders",
                HttpMethod.POST,
                new HttpEntity<>(new PlaceOrderRequest(List.of(new PlaceOrderRequest.OrderItemRequest(productId, quantity))), headers),
                OrderResponse.class
        );
    }

    protected KafkaConsumer<String, String> createConsumerAtEnd(String groupId, String topic) {
        Map<String, Object> props = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, groupId,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest",
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class
        );
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        List<PartitionInfo> partitionInfos = consumer.partitionsFor(topic, Duration.ofSeconds(10));
        List<TopicPartition> partitions = partitionInfos.stream()
                .map(info -> new TopicPartition(info.topic(), info.partition()))
                .toList();
        consumer.assign(partitions);
        consumer.seekToEnd(partitions);
        // Materialize initial end offsets synchronously before producers send test messages.
        partitions.forEach(consumer::position);
        return consumer;
    }

    protected List<ConsumerRecord<String, String>> pollUntilMatchingCount(
            KafkaConsumer<String, String> consumer,
            Duration timeout,
            int expectedCount,
            java.util.function.Predicate<ConsumerRecord<String, String>> filter
    ) {
        List<ConsumerRecord<String, String>> matched = new ArrayList<>();
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline && matched.size() < expectedCount) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));
            for (ConsumerRecord<String, String> record : records) {
                if (filter.test(record)) {
                    matched.add(record);
                }
            }
        }
        return matched;
    }

    protected void awaitCondition(Duration timeout, String description, BooleanSupplier condition)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(100);
        }
        assertThat(condition.getAsBoolean())
                .withFailMessage("Timed out after %s waiting for: %s", timeout, description)
                .isTrue();
    }
}

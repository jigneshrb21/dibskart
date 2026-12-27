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
import com.dibskart.payment.FakePaymentGateway;
import com.dibskart.product.CreateProductRequest;
import com.dibskart.product.ProductResponse;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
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
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
public abstract class AbstractPhase2IntegrationTest {

    static final DockerImageName POSTGRES_IMAGE = DockerImageName.parse("postgres:16.6-alpine");
    static final DockerImageName KAFKA_IMAGE = DockerImageName.parse("apache/kafka:3.8.1");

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

    static {
        POSTGRES.start();
        KAFKA.start();
    }

    @DynamicPropertySource
    static void configureContainers(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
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

    private volatile String cachedDefaultCustomerToken;

    @BeforeEach
    void cleanDatabase() {
        fakePaymentGateway.reset();
        cachedDefaultCustomerToken = null;
        jdbcTemplate.execute(
                "TRUNCATE TABLE order_activity_items, cart_items, carts, order_items, payment_refunds, payments, saga_processed_events, order_activity, outbox_events, orders, inventory, products, users CASCADE"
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

package com.dibskart;

import com.dibskart.auth.AdminBootstrapService;
import com.dibskart.auth.AuthResponse;
import com.dibskart.auth.LoginRequest;
import com.dibskart.auth.RegisterRequest;
import com.dibskart.auth.UserResponse;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@org.springframework.test.context.TestPropertySource(properties = {
        "dibskart.outbox.scheduler-enabled=false",
        "dibskart.payment.expiry-scheduler-enabled=false",
        "dibskart.payment.recovery-scheduler-enabled=false",
        "spring.kafka.listener.auto-startup=false",
        "spring.kafka.admin.auto-create=false",
        "dibskart.cache.catalog.enabled=false",
        "dibskart.rate-limit.enabled=false",
        "management.server.port=0",
        "dibskart.metrics.schedulers-enabled=false"
})
public abstract class AbstractPostgresIntegrationTest {

    static final DockerImageName POSTGRES_IMAGE = DockerImageName.parse("postgres:16.6-alpine");
    static final DockerImageName REDIS_IMAGE = DockerImageName.parse("redis:7.4-alpine");

    protected static final String TEST_JWT_SECRET = "dibskart-test-jwt-secret-key-at-least-32-bytes!";
    protected static final String TEST_ADMIN_EMAIL = "admin@dibskart.test";
    protected static final String TEST_ADMIN_PASSWORD = "AdminTestPassword123!";

    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>(POSTGRES_IMAGE)
            .withDatabaseName("dibskart_test")
            .withUsername("dibskart_test")
            .withPassword("dibskart_test");

    protected static final GenericContainer<?> REDIS = new GenericContainer<>(REDIS_IMAGE)
            .withExposedPorts(6379);

    static {
        POSTGRES.start();
        REDIS.start();
    }

    @DynamicPropertySource
    static void configureDatasource(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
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
    protected AdminBootstrapService adminBootstrapService;

    @Autowired(required = false)
    protected StringRedisTemplate redisTemplate;

    @BeforeEach
    void cleanDatabase() {
        jdbcTemplate.execute(
                "TRUNCATE TABLE notifications, order_activity_items, cart_items, carts, order_items, flash_sale_user_purchases, flash_sales, payment_refunds, payments, saga_processed_events, order_activity, outbox_events, orders, inventory, products, users CASCADE"
        );
        if (redisTemplate != null) {
            try {
                redisTemplate.execute((RedisCallback<Void>) connection -> {
                    connection.serverCommands().flushDb();
                    return null;
                });
            } catch (RuntimeException ignored) {
            }
        }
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

    protected HttpHeaders bearerHeaders(String token) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.setBearerAuth(token);
        return headers;
    }
}

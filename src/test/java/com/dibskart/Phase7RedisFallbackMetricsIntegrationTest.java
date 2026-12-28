package com.dibskart;

import com.dibskart.auth.LoginRequest;
import com.dibskart.catalog.ProductPageResponse;
import jakarta.persistence.EntityManagerFactory;
import org.hibernate.SessionFactory;
import org.hibernate.stat.Statistics;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.net.URI;

import static org.assertj.core.api.Assertions.assertThat;

@AutoConfigureObservability
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class Phase7RedisFallbackMetricsIntegrationTest {

    private static final String TEST_JWT_SECRET =
            "dibskart-phase7-redis-fallback-test-secret-at-least-32-bytes";
    private static final String TEST_ADMIN_EMAIL = "admin-p7-down@dibskart.test";
    private static final String TEST_ADMIN_PASSWORD = "AdminDownPass123!";

    static final PostgreSQLContainer<?> POSTGRES =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:16.6-alpine"))
                    .withDatabaseName("dibskart_p7_redis_down")
                    .withUsername("dibskart")
                    .withPassword("dibskart");

    static final GenericContainer<?> REDIS =
            new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine"))
                    .withExposedPorts(6379);

    static {
        POSTGRES.start();
        REDIS.start();
    }

    @LocalServerPort
    private int port;

    @LocalManagementPort
    private int managementPort;

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private EntityManagerFactory entityManagerFactory;

    @DynamicPropertySource
    static void registerProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", POSTGRES::getJdbcUrl);
        registry.add("spring.datasource.username", POSTGRES::getUsername);
        registry.add("spring.datasource.password", POSTGRES::getPassword);
        registry.add("spring.data.redis.host", REDIS::getHost);
        registry.add("spring.data.redis.port", () -> REDIS.getMappedPort(6379));
        registry.add("spring.data.redis.timeout", () -> "300ms");
        registry.add("spring.data.redis.connect-timeout", () -> "300ms");
        registry.add("dibskart.security.jwt.secret", () -> TEST_JWT_SECRET);
        registry.add("dibskart.security.bootstrap-admin.email", () -> TEST_ADMIN_EMAIL);
        registry.add("dibskart.security.bootstrap-admin.password", () -> TEST_ADMIN_PASSWORD);
        registry.add("dibskart.cache.catalog.enabled", () -> "true");
        registry.add("dibskart.rate-limit.enabled", () -> "true");
        registry.add("dibskart.outbox.scheduler-enabled", () -> "false");
        registry.add("dibskart.payment.expiry-poll-interval-ms", () -> "600000");
        registry.add("dibskart.payment.recovery-poll-interval-ms", () -> "600000");
        registry.add("dibskart.metrics.schedulers-enabled", () -> "false");
        registry.add("spring.kafka.listener.auto-startup", () -> "false");
        registry.add("spring.kafka.admin.auto-create", () -> "false");
        registry.add("management.server.port", () -> "0");
        registry.add("spring.jpa.properties.hibernate.generate_statistics", () -> "true");
    }

    @AfterAll
    static void stopContainers() {
        if (REDIS.isRunning()) {
            REDIS.stop();
        }
        if (POSTGRES.isRunning()) {
            POSTGRES.stop();
        }
    }

    @Test
    void redisDownKeepsHealthUpAndIncrementsFallbackCounters() {
        String apiBase = "http://localhost:" + port;
        String mgmtBase = "http://localhost:" + managementPort;

        // Warm Redis connection, then stop the dedicated Redis container.
        assertThat(restTemplate.getForEntity(URI.create(apiBase + "/api/v1/products"), ProductPageResponse.class)
                .getStatusCode()).isEqualTo(HttpStatus.OK);
        REDIS.stop();

        // Health MUST remain UP even when Redis is down.
        ResponseEntity<String> health = restTemplate.getForEntity(mgmtBase + "/actuator/health", String.class);
        assertThat(health.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(health.getBody()).contains("\"status\":\"UP\"");

        // Trigger catalog cache fallback and rate limiter fallback.
        assertThat(restTemplate.getForEntity(URI.create(apiBase + "/api/v1/products"), ProductPageResponse.class)
                .getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(restTemplate.postForEntity(
                apiBase + "/api/v1/auth/login",
                new LoginRequest(TEST_ADMIN_EMAIL, TEST_ADMIN_PASSWORD),
                String.class
        ).getStatusCode()).isEqualTo(HttpStatus.OK);

        Statistics stats = entityManagerFactory.unwrap(SessionFactory.class).getStatistics();
        stats.clear();
        ResponseEntity<String> prom = restTemplate.getForEntity(mgmtBase + "/actuator/prometheus", String.class);
        assertThat(prom.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(stats.getPrepareStatementCount()).isZero();
        String body = prom.getBody();
        assertThat(body).isNotNull();
        assertThat(readFallbackCount(body, "catalog_cache", "version_read")).isGreaterThanOrEqualTo(1.0);
        assertThat(readFallbackCount(body, "rate_limiter", "check")).isGreaterThanOrEqualTo(1.0);
    }

    private double readFallbackCount(String scrape, String component, String operation) {
        String targetComponent = "component=\"" + component + "\"";
        String targetOp = "operation=\"" + operation + "\"";
        for (String line : scrape.split("\n")) {
            if (line.startsWith("dibskart_redis_fallbacks_total{")
                    && line.contains(targetComponent)
                    && line.contains(targetOp)) {
                String[] parts = line.trim().split("\\s+");
                return Double.parseDouble(parts[parts.length - 1]);
            }
        }
        throw new AssertionError("Missing redis fallback metric for " + component + ":" + operation);
    }
}

package com.dibskart.metrics;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class OutboxMetricsCollector {

    private static final Logger log = LoggerFactory.getLogger(OutboxMetricsCollector.class);

    // Covers every unpublished row, including claimed (locked_until set) and retrying (attempts > 0) rows.
    static final String UNPUBLISHED_OUTBOX_STATS_SQL = """
            SELECT COUNT(*) AS pending_count,
                   COALESCE(EXTRACT(EPOCH FROM (NOW() - MIN(created_at))), 0) AS oldest_age_seconds
            FROM outbox_events
            WHERE status <> 'PUBLISHED'
            """;

    private final JdbcTemplate jdbcTemplate;
    private final DibskartMetrics metrics;
    private final MetricsProperties properties;

    OutboxMetricsCollector(
            JdbcTemplate jdbcTemplate,
            DibskartMetrics metrics,
            MetricsProperties properties
    ) {
        this.jdbcTemplate = jdbcTemplate;
        this.metrics = metrics;
        this.properties = properties;
    }

    @Scheduled(fixedDelayString = "${dibskart.metrics.outbox-poll-interval-ms:5000}")
    public void scheduledRefresh() {
        if (!properties.schedulersEnabled()) {
            return;
        }
        refreshOutboxMetrics();
    }

    public void refreshOutboxMetrics() {
        try {
            OutboxStats stats = jdbcTemplate.queryForObject(
                    UNPUBLISHED_OUTBOX_STATS_SQL,
                    (rs, rowNum) -> new OutboxStats(
                            rs.getLong("pending_count"),
                            rs.getDouble("oldest_age_seconds")
                    )
            );
            if (stats == null) {
                metrics.markOutboxMetricsUnavailable();
                return;
            }
            metrics.updateOutboxMetrics(stats.pendingCount(), stats.oldestAgeSeconds());
        } catch (RuntimeException ex) {
            metrics.markOutboxMetricsUnavailable();
            log.warn("Failed refreshing outbox metrics: {}", ex.getMessage());
        }
    }

    private record OutboxStats(long pendingCount, double oldestAgeSeconds) {
    }
}

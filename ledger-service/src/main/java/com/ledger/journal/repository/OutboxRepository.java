package com.ledger.journal.repository;

import com.ledger.journal.model.OutboxEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.UUID;

/**
 * Repository for Outbox Pattern implementation.
 * Persists events to be published to Kafka via Debezium CDC.
 */
@Repository
@RequiredArgsConstructor
@Slf4j
public class OutboxRepository {

    private final JdbcTemplate jdbcTemplate;

    /**
     * Insert a new outbox event within the current transaction.
     * Debezium will pick up this event and publish it to Kafka.
     */
    public UUID insert(OutboxEvent event) {
        String sql = """
            INSERT INTO outbox_events (
                id, aggregate_type, aggregate_id, event_type,
                topic, kafka_key, payload, idempotency_key, trace_id, created_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?::jsonb, ?, ?, ?)
            RETURNING id
            """;

        UUID id = event.getId() != null ? event.getId() : UUID.randomUUID();
        Instant now = Instant.now();

        jdbcTemplate.update(sql,
                id,
                event.getAggregateType(),
                event.getAggregateId(),
                event.getEventType(),
                event.getTopic(),
                event.getKafkaKey(),
                event.getPayload(),
                event.getIdempotencyKey(),
                event.getTraceId(),
                Timestamp.from(now));

        log.debug("Inserted outbox event: id={}, aggregateType={}, aggregateId={}, topic={}",
                id, event.getAggregateType(), event.getAggregateId(), event.getTopic());

        return id;
    }

    /**
     * Mark event as processed (optional, for monitoring).
     * This is typically not needed as Debezium handles deletion/marking.
     */
    public void markProcessed(UUID eventId) {
        String sql = """
            UPDATE outbox_events
            SET processed = TRUE, processed_at = ?
            WHERE id = ?
            """;

        int rows = jdbcTemplate.update(sql, Timestamp.from(Instant.now()), eventId);
        log.debug("Marked outbox event as processed: id={}, rows={}", eventId, rows);
    }

    /**
     * Delete old processed events (cleanup).
     * Should be called periodically via scheduled job.
     */
    public int deleteProcessedEvents(int retentionHours) {
        String sql = """
            DELETE FROM outbox_events
            WHERE processed = TRUE
              AND processed_at < ?
            """;

        Instant cutoff = Instant.now().minusSeconds(retentionHours * 3600L);
        int deleted = jdbcTemplate.update(sql, Timestamp.from(cutoff));

        log.info("Deleted {} processed outbox events older than {} hours", deleted, retentionHours);
        return deleted;
    }

    /**
     * Count pending (unprocessed) events for monitoring.
     */
    public long countPending() {
        String sql = """
            SELECT COUNT(*)
            FROM outbox_events
            WHERE processed = FALSE
            """;

        Long count = jdbcTemplate.queryForObject(sql, Long.class);
        return count != null ? count : 0L;
    }
}
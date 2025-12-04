package com.ledger.journal.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.ledger.journal.model.OutboxEvent;
import com.ledger.journal.repository.OutboxRepository;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.Map;
import java.util.UUID;

/**
 * Service for managing outbox events in the Transactional Outbox Pattern.
 * This service writes events to the outbox table within the same transaction
 * as business data. Debezium CDC will then publish these events to Kafka.
 *
 * Benefits:
 * - Exactly-once delivery guarantee (atomicity with business transaction)
 * - No dual-write problem (database + Kafka)
 * - Automatic retry via Debezium
 * - Event ordering preserved via Kafka partitioning
 */
@Service
@Slf4j
public class OutboxService {

    private final OutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;
    private final Counter outboxEventsCounter;

    public OutboxService(
            OutboxRepository outboxRepository,
            ObjectMapper objectMapper,
            MeterRegistry meterRegistry) {
        this.outboxRepository = outboxRepository;
        this.objectMapper = objectMapper;
        this.outboxEventsCounter = Counter.builder("outbox.events.created")
                .description("Total outbox events created")
                .register(meterRegistry);
    }

    /**
     * Publish event to outbox table.
     * MUST be called within an active transaction.
     *
     * @param aggregateType Type of business entity (e.g., "LEDGER", "SAGA")
     * @param aggregateId   Unique identifier of the entity
     * @param eventType     Type of event (e.g., "LedgerPosted")
     * @param topic         Target Kafka topic
     * @param kafkaKey      Kafka message key for partitioning
     * @param payload       Event data as Map
     * @param idempotencyKey Optional: link to idempotency record
     * @return UUID of created outbox event
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public UUID publishEvent(
            String aggregateType,
            String aggregateId,
            String eventType,
            String topic,
            String kafkaKey,
            Map<String, Object> payload,
            String idempotencyKey) {

        try {
            // Serialize payload to JSON
            String payloadJson = objectMapper.writeValueAsString(payload);

            // Build outbox event
            OutboxEvent event = OutboxEvent.builder()
                    .aggregateType(aggregateType)
                    .aggregateId(aggregateId)
                    .eventType(eventType)
                    .topic(topic)
                    .kafkaKey(kafkaKey)
                    .payload(payloadJson)
                    .idempotencyKey(idempotencyKey)
                    .traceId(generateTraceId())
                    .build();

            // Insert into outbox table (within transaction)
            UUID eventId = outboxRepository.insert(event);

            outboxEventsCounter.increment();

            log.info("Published event to outbox: eventId={}, aggregateType={}, aggregateId={}, topic={}",
                    eventId, aggregateType, aggregateId, topic);

            return eventId;

        } catch (JsonProcessingException e) {
            log.error("Failed to serialize event payload: aggregateType={}, aggregateId={}",
                    aggregateType, aggregateId, e);
            throw new RuntimeException("Failed to publish event to outbox", e);
        }
    }

    /**
     * Publish event with simplified parameters.
     */
    @Transactional(propagation = Propagation.MANDATORY)
    public UUID publishEvent(
            String aggregateType,
            String aggregateId,
            String eventType,
            String topic,
            String kafkaKey,
            Map<String, Object> payload) {
        return publishEvent(aggregateType, aggregateId, eventType, topic, kafkaKey, payload, null);
    }

    /**
     * Generate trace ID for distributed tracing.
     * In production, use OpenTelemetry or similar framework.
     */
    private String generateTraceId() {
        return UUID.randomUUID().toString();
    }

    /**
     * Cleanup old processed events.
     * Should be called periodically via @Scheduled job.
     */
    @Transactional
    public int cleanupProcessedEvents(int retentionHours) {
        log.info("Starting outbox cleanup for events older than {} hours", retentionHours);
        int deleted = outboxRepository.deleteProcessedEvents(retentionHours);
        log.info("Outbox cleanup completed: deleted {} events", deleted);
        return deleted;
    }

    /**
     * Get count of pending events for monitoring.
     */
    public long getPendingEventCount() {
        return outboxRepository.countPending();
    }
}
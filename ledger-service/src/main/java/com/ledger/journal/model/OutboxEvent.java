package com.ledger.journal.model;

import lombok.Builder;
import lombok.Data;

import java.time.Instant;
import java.util.UUID;

/**
 * Outbox Event entity for Transactional Outbox Pattern.
 * Events are persisted in the database within the same transaction as business data,
 * then published to Kafka by Debezium CDC.
 */
@Data
@Builder
public class OutboxEvent {
    private UUID id;
    private String aggregateType;   // e.g., "LEDGER", "SAGA_COMPENSATION"
    private String aggregateId;     // e.g., transaction_id, saga_id
    private String eventType;       // e.g., "LedgerPosted", "SagaCompensated"
    private String topic;           // Target Kafka topic
    private String kafkaKey;        // Kafka message key for partitioning
    private String payload;         // JSON payload
    private String idempotencyKey;  // Optional: link to idempotency_store
    private String traceId;         // For distributed tracing
    private Instant createdAt;
    private Boolean processed;
    private Instant processedAt;
}
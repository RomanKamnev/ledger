-- ============================================================================
-- Outbox Pattern Implementation for Transactional Outbox + Debezium
-- ============================================================================

-- ============================================================================
-- OUTBOX EVENTS TABLE
-- Stores events to be published to Kafka within the same transaction as
-- business data changes. Debezium will read from this table and publish
-- to Kafka, ensuring exactly-once delivery semantics.
-- ============================================================================
CREATE TABLE IF NOT EXISTS outbox_events (
    id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),

    -- Event identification
    aggregate_type VARCHAR(255) NOT NULL,  -- e.g., 'LEDGER', 'SAGA_COMPENSATION'
    aggregate_id VARCHAR(255) NOT NULL,    -- e.g., transaction_id, saga_id
    event_type VARCHAR(255) NOT NULL,      -- e.g., 'LedgerPosted', 'SagaCompensated'

    -- Kafka routing
    topic VARCHAR(255) NOT NULL,           -- Target Kafka topic
    kafka_key VARCHAR(255) NOT NULL,       -- Kafka message key for partitioning

    -- Event payload
    payload JSONB NOT NULL,                -- Event data as JSON

    -- Metadata
    idempotency_key VARCHAR(255),          -- Optional: link to idempotency_store
    trace_id VARCHAR(255),                 -- For distributed tracing

    -- Timestamps
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    -- Processing tracking (optional, for monitoring)
    processed BOOLEAN NOT NULL DEFAULT FALSE,
    processed_at TIMESTAMPTZ
);

-- Indexes for performance
CREATE INDEX idx_outbox_created_at ON outbox_events(created_at);
CREATE INDEX idx_outbox_processed ON outbox_events(processed, created_at);
CREATE INDEX idx_outbox_aggregate ON outbox_events(aggregate_type, aggregate_id);
CREATE INDEX idx_outbox_idempotency ON outbox_events(idempotency_key) WHERE idempotency_key IS NOT NULL;

-- ============================================================================
-- PUBLICATION for Debezium CDC - Outbox Pattern
-- ============================================================================

-- Add outbox_events to existing publication or create new one
-- Option 1: Extend existing publication
ALTER PUBLICATION ledger_publication ADD TABLE outbox_events;

-- Option 2: Create separate publication (commented out, use if needed)
-- CREATE PUBLICATION outbox_publication FOR TABLE outbox_events;

-- ============================================================================
-- FUNCTION: Cleanup old processed outbox events
-- Run this periodically via cron job or scheduled task
-- ============================================================================
CREATE OR REPLACE FUNCTION cleanup_outbox_events(retention_hours INT DEFAULT 24)
RETURNS INT AS $$
DECLARE
    deleted_count INT;
BEGIN
    DELETE FROM outbox_events
    WHERE processed = TRUE
      AND processed_at < NOW() - (retention_hours || ' hours')::INTERVAL;

    GET DIAGNOSTICS deleted_count = ROW_COUNT;

    RETURN deleted_count;
END;
$$ LANGUAGE plpgsql;

-- ============================================================================
-- OPTIONAL: Automatic cleanup trigger (disabled by default)
-- Enable this if you want automatic cleanup
-- ============================================================================

-- Create a background job table for tracking cleanup
CREATE TABLE IF NOT EXISTS outbox_cleanup_log (
    id BIGSERIAL PRIMARY KEY,
    deleted_count INT NOT NULL,
    retention_hours INT NOT NULL,
    execution_time INTERVAL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Function to auto-mark events as processed after Debezium reads them
-- Note: This is optional. Debezium doesn't delete records by default.
-- We rely on the 'processed' flag being updated by a separate process or
-- by Debezium SMT (Single Message Transform)
CREATE OR REPLACE FUNCTION mark_outbox_event_processed()
RETURNS TRIGGER AS $$
BEGIN
    -- This trigger would be called by a custom process
    -- For now, we'll update processed flag manually or via scheduled job
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- ============================================================================
-- COMMENTS
-- ============================================================================

COMMENT ON TABLE outbox_events IS 'Transactional outbox for reliable event publishing via Debezium CDC';
COMMENT ON COLUMN outbox_events.aggregate_type IS 'Type of business entity (LEDGER, SAGA, etc.)';
COMMENT ON COLUMN outbox_events.aggregate_id IS 'Unique identifier of the business entity';
COMMENT ON COLUMN outbox_events.event_type IS 'Type of event (LedgerPosted, SagaCompensated, etc.)';
COMMENT ON COLUMN outbox_events.topic IS 'Target Kafka topic for this event';
COMMENT ON COLUMN outbox_events.kafka_key IS 'Kafka message key for partitioning and ordering';
COMMENT ON COLUMN outbox_events.payload IS 'Event payload as JSON';
COMMENT ON COLUMN outbox_events.processed IS 'Flag indicating if event was published to Kafka';

-- ============================================================================
-- GRANTS (adjust based on your security requirements)
-- ============================================================================

-- Grant permissions to application user
-- GRANT SELECT, INSERT ON outbox_events TO ledger_app;
-- GRANT USAGE, SELECT ON SEQUENCE outbox_events_id_seq TO ledger_app;

-- Grant permissions to Debezium user (read-only)
-- CREATE USER debezium_user WITH PASSWORD 'change_me_in_production';
-- GRANT CONNECT ON DATABASE ledger_db TO debezium_user;
-- GRANT USAGE ON SCHEMA public TO debezium_user;
-- GRANT SELECT ON outbox_events TO debezium_user;
-- GRANT SELECT ON pg_catalog.pg_publication TO debezium_user;
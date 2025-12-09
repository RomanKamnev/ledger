-- CockroachDB Read-Side Schema for Ledger Platform
-- This database contains denormalized, optimized read projections
-- Data flows: PostgreSQL (write) → Flink CDC → CockroachDB (read)

-- Create database
CREATE DATABASE IF NOT EXISTS ledger_read;
USE ledger_read;

-- Account Balance Projection (main query table)
CREATE TABLE account_balances (
    account_id UUID PRIMARY KEY,
    available_balance DECIMAL(19,4) NOT NULL DEFAULT 0,
    pending_balance DECIMAL(19,4) NOT NULL DEFAULT 0,
    reserved_balance DECIMAL(19,4) NOT NULL DEFAULT 0,
    last_entry_id BIGINT NOT NULL,
    last_updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    version BIGINT NOT NULL DEFAULT 0,

    INDEX idx_last_updated (last_updated_at DESC),
    INDEX idx_version (version DESC)
);

-- Account Summary (with metadata)
CREATE TABLE account_summaries (
    account_id UUID PRIMARY KEY,
    account_type VARCHAR(50) NOT NULL,
    currency VARCHAR(3) NOT NULL DEFAULT 'USD',
    status VARCHAR(20) NOT NULL DEFAULT 'ACTIVE',
    total_debits DECIMAL(19,4) NOT NULL DEFAULT 0,
    total_credits DECIMAL(19,4) NOT NULL DEFAULT 0,
    transaction_count BIGINT NOT NULL DEFAULT 0,
    first_transaction_at TIMESTAMP,
    last_transaction_at TIMESTAMP,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),

    INDEX idx_account_type (account_type),
    INDEX idx_currency (currency),
    INDEX idx_status (status)
);

-- Transaction History (recent transactions for quick lookup)
CREATE TABLE transaction_history (
    transaction_id UUID PRIMARY KEY,
    account_id UUID NOT NULL,
    entry_id BIGINT NOT NULL,
    transaction_type VARCHAR(50) NOT NULL,
    amount DECIMAL(19,4) NOT NULL,
    balance_after DECIMAL(19,4) NOT NULL,
    counterparty_account_id UUID,
    idempotency_key UUID,
    description TEXT,
    metadata JSONB,
    created_at TIMESTAMP NOT NULL,

    INDEX idx_account_created (account_id, created_at DESC),
    INDEX idx_idempotency (idempotency_key),
    INDEX idx_entry (entry_id)
) WITH (ttl_expiration_expression = 'created_at + INTERVAL ''90 days''');

-- Payment Status Projection (for payment queries)
CREATE TABLE payment_status (
    payment_id UUID PRIMARY KEY,
    idempotency_key UUID UNIQUE NOT NULL,
    source_account_id UUID NOT NULL,
    destination_account_id UUID NOT NULL,
    amount DECIMAL(19,4) NOT NULL,
    currency VARCHAR(3) NOT NULL DEFAULT 'USD',
    status VARCHAR(20) NOT NULL,
    saga_state VARCHAR(50),
    debit_entry_id BIGINT,
    credit_entry_id BIGINT,
    failure_reason TEXT,
    created_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP NOT NULL,
    completed_at TIMESTAMP,

    INDEX idx_source_account (source_account_id, created_at DESC),
    INDEX idx_destination_account (destination_account_id, created_at DESC),
    INDEX idx_status (status),
    INDEX idx_idempotency (idempotency_key),
    INDEX idx_created (created_at DESC)
);

-- Daily Account Aggregates (for analytics)
CREATE TABLE daily_account_aggregates (
    account_id UUID NOT NULL,
    date DATE NOT NULL,
    opening_balance DECIMAL(19,4) NOT NULL,
    closing_balance DECIMAL(19,4) NOT NULL,
    total_debits DECIMAL(19,4) NOT NULL DEFAULT 0,
    total_credits DECIMAL(19,4) NOT NULL DEFAULT 0,
    transaction_count INT NOT NULL DEFAULT 0,

    PRIMARY KEY (account_id, date),
    INDEX idx_date (date DESC)
);

-- CDC Offset Tracking (for Flink checkpointing)
CREATE TABLE cdc_offsets (
    source_name VARCHAR(100) PRIMARY KEY,
    offset_data JSONB NOT NULL,
    last_updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

-- Data Quality Metrics (for reconciliation)
CREATE TABLE data_quality_metrics (
    metric_id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    metric_type VARCHAR(50) NOT NULL,
    account_id UUID,
    expected_value DECIMAL(19,4),
    actual_value DECIMAL(19,4),
    difference DECIMAL(19,4),
    status VARCHAR(20) NOT NULL,
    checked_at TIMESTAMP NOT NULL DEFAULT NOW(),
    resolved_at TIMESTAMP,

    INDEX idx_status (status),
    INDEX idx_checked (checked_at DESC),
    INDEX idx_account (account_id)
);

-- Materialized View for Account Statistics
CREATE MATERIALIZED VIEW account_statistics AS
SELECT
    ab.account_id,
    ab.available_balance,
    ab.pending_balance,
    as_summary.total_debits,
    as_summary.total_credits,
    as_summary.transaction_count,
    as_summary.last_transaction_at,
    ab.last_updated_at
FROM account_balances ab
LEFT JOIN account_summaries as_summary ON ab.account_id = as_summary.account_id;

-- Comments for documentation
COMMENT ON TABLE account_balances IS 'Real-time account balances, updated via Flink CDC from PostgreSQL ledger';
COMMENT ON TABLE payment_status IS 'Payment tracking with SAGA state, denormalized for fast queries';
COMMENT ON TABLE transaction_history IS 'Recent transaction history with 90-day TTL for fast lookups';
COMMENT ON TABLE data_quality_metrics IS 'Reconciliation tracking between PostgreSQL source and CRDB projection';

-- Grant permissions (for Flink job)
CREATE USER IF NOT EXISTS flink_user WITH PASSWORD 'flink_password';
GRANT ALL ON DATABASE ledger_read TO flink_user;
GRANT ALL ON TABLE account_balances TO flink_user;
GRANT ALL ON TABLE account_summaries TO flink_user;
GRANT ALL ON TABLE transaction_history TO flink_user;
GRANT ALL ON TABLE payment_status TO flink_user;
GRANT ALL ON TABLE daily_account_aggregates TO flink_user;
GRANT ALL ON TABLE cdc_offsets TO flink_user;
GRANT ALL ON TABLE data_quality_metrics TO flink_user;
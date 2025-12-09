-- CockroachDB Multi-Region Configuration for Ledger Platform
-- This configures geo-distributed read-side with low-latency queries

-- Create database with multi-region support
CREATE DATABASE IF NOT EXISTS ledger_read;

-- Set primary region (where PostgreSQL is located)
ALTER DATABASE ledger_read SET PRIMARY REGION "us-east1";

-- Add secondary regions for geo-distribution
ALTER DATABASE ledger_read ADD REGION "us-west1";
ALTER DATABASE ledger_read ADD REGION "eu-west1";

-- Configure survival goal (survive region failure)
ALTER DATABASE ledger_read SURVIVE REGION FAILURE;

USE ledger_read;

-- Enable follower reads for low-latency queries from any region
SET CLUSTER SETTING kv.closed_timestamp.target_duration = '1s';
SET CLUSTER SETTING kv.follower_read.target_multiple = 3;

-- Account Balances with REGIONAL BY ROW (data partitioned by account region)
CREATE TABLE account_balances (
    account_id UUID PRIMARY KEY,
    available_balance DECIMAL(19,4) NOT NULL DEFAULT 0,
    pending_balance DECIMAL(19,4) NOT NULL DEFAULT 0,
    reserved_balance DECIMAL(19,4) NOT NULL DEFAULT 0,
    last_entry_id BIGINT NOT NULL,
    last_updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    version BIGINT NOT NULL DEFAULT 0,

    -- Region hint for geo-partitioning
    region STRING AS (
        CASE
            WHEN substring(account_id::STRING, 1, 1) IN ('0','1','2') THEN 'us-east1'
            WHEN substring(account_id::STRING, 1, 1) IN ('3','4','5') THEN 'us-west1'
            WHEN substring(account_id::STRING, 1, 1) IN ('6','7','8','9') THEN 'eu-west1'
            ELSE 'us-east1'
        END
    ) STORED,

    INDEX idx_last_updated (last_updated_at DESC),
    INDEX idx_version (version DESC),
    INDEX idx_region (region)
) LOCALITY REGIONAL BY ROW AS region;

-- Account Summaries (GLOBAL table for cross-region queries)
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
) LOCALITY GLOBAL;

-- Transaction History with TTL (partitioned by region)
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

    -- Region hint based on account_id
    region STRING AS (
        CASE
            WHEN substring(account_id::STRING, 1, 1) IN ('0','1','2') THEN 'us-east1'
            WHEN substring(account_id::STRING, 1, 1) IN ('3','4','5') THEN 'us-west1'
            WHEN substring(account_id::STRING, 1, 1) IN ('6','7','8','9') THEN 'eu-west1'
            ELSE 'us-east1'
        END
    ) STORED,

    INDEX idx_account_created (account_id, created_at DESC),
    INDEX idx_idempotency (idempotency_key),
    INDEX idx_entry (entry_id)
) LOCALITY REGIONAL BY ROW AS region
  WITH (ttl_expiration_expression = 'created_at + INTERVAL ''90 days''');

-- Payment Status (REGIONAL BY TABLE in primary region for strong consistency)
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
) LOCALITY REGIONAL BY TABLE IN PRIMARY REGION;

-- Daily aggregates (GLOBAL for analytics)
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
) LOCALITY GLOBAL;

-- CDC Offset tracking (REGIONAL BY TABLE in primary region)
CREATE TABLE cdc_offsets (
    source_name VARCHAR(100) PRIMARY KEY,
    offset_data JSONB NOT NULL,
    last_updated_at TIMESTAMP NOT NULL DEFAULT NOW()
) LOCALITY REGIONAL BY TABLE IN PRIMARY REGION;

-- Data quality metrics for reconciliation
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
) LOCALITY REGIONAL BY TABLE IN PRIMARY REGION;

-- Grant permissions
CREATE USER IF NOT EXISTS flink_user WITH PASSWORD 'flink_password';
GRANT ALL ON DATABASE ledger_read TO flink_user;
GRANT ALL ON TABLE account_balances TO flink_user;
GRANT ALL ON TABLE account_summaries TO flink_user;
GRANT ALL ON TABLE transaction_history TO flink_user;
GRANT ALL ON TABLE payment_status TO flink_user;
GRANT ALL ON TABLE daily_account_aggregates TO flink_user;
GRANT ALL ON TABLE cdc_offsets TO flink_user;
GRANT ALL ON TABLE data_quality_metrics TO flink_user;

-- Show region configuration
SHOW REGIONS FROM DATABASE ledger_read;
SHOW SURVIVAL GOAL FROM DATABASE ledger_read;

-- Show table localities
SELECT
    table_name,
    locality
FROM [SHOW TABLES FROM ledger_read]
WHERE schema_name = 'public';

-- Performance settings for geo-distributed setup
SET CLUSTER SETTING sql.defaults.results_buffer_size = '32 MiB';
SET CLUSTER SETTING sql.defaults.vectorize = 'on';
SET CLUSTER SETTING sql.stats.automatic_collection.enabled = true;
SET CLUSTER SETTING sql.stats.automatic_collection.min_stale_rows = 500;

-- Enable query optimization for multi-region
SET CLUSTER SETTING sql.defaults.locality_optimized_partitioned_index_scan.enabled = true;

COMMIT;
-- ============================================================================
-- Ledger Journal Schema
-- Double-entry bookkeeping with strict consistency guarantees
-- ============================================================================

-- Create extension for UUID generation
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- ============================================================================
-- SEQUENCE for gap-free offset generation
-- ============================================================================
CREATE SEQUENCE IF NOT EXISTS ledger_offset_seq
    START WITH 1
    INCREMENT BY 1
    NO CYCLE;

-- ============================================================================
-- IDEMPOTENCY STORE
-- Ensures exactly-once semantics for payment commands
-- ============================================================================
CREATE TABLE IF NOT EXISTS idempotency_store (
    idempotency_key VARCHAR(255) PRIMARY KEY,
    request_hash VARCHAR(64) NOT NULL,
    response_json JSONB NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'PENDING',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_idempotency_created ON idempotency_store(created_at);
CREATE INDEX idx_idempotency_status ON idempotency_store(status);

-- ============================================================================
-- LEDGER JOURNAL
-- Immutable append-only log of all financial transactions
-- Uses double-entry bookkeeping: one row = one entry with debit/credit
-- ============================================================================
CREATE TABLE IF NOT EXISTS ledger_journal (
    offset BIGINT PRIMARY KEY DEFAULT nextval('ledger_offset_seq'),
    
    -- Transaction identification
    transaction_id UUID NOT NULL,
    idempotency_key VARCHAR(255) NOT NULL,
    request_hash VARCHAR(64) NOT NULL,
    
    -- Double-entry bookkeeping
    account_id VARCHAR(100) NOT NULL,
    entry_type VARCHAR(10) NOT NULL CHECK (entry_type IN ('DEBIT', 'CREDIT')),
    
    -- Financial data
    amount NUMERIC(19, 4) NOT NULL CHECK (amount > 0),
    currency VARCHAR(3) NOT NULL,
    
    -- Metadata
    description TEXT,
    metadata JSONB,
    
    -- Timestamps
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    
    -- Foreign key to idempotency
    CONSTRAINT fk_idempotency FOREIGN KEY (idempotency_key)
        REFERENCES idempotency_store(idempotency_key)
);

-- Indexes for performance
CREATE INDEX idx_ledger_transaction_id ON ledger_journal(transaction_id);
CREATE INDEX idx_ledger_idempotency ON ledger_journal(idempotency_key);
CREATE INDEX idx_ledger_account_id ON ledger_journal(account_id);
CREATE INDEX idx_ledger_created_at ON ledger_journal(created_at);
CREATE INDEX idx_ledger_account_created ON ledger_journal(account_id, created_at);

-- Index for balance calculations
CREATE INDEX idx_ledger_account_entry_type ON ledger_journal(account_id, entry_type);

-- ============================================================================
-- ACCOUNT BALANCES (Projection)
-- Materialized view of current account balances
-- Updated by Balance Projection Service via CDC
-- ============================================================================
CREATE TABLE IF NOT EXISTS account_balances (
    account_id VARCHAR(100) PRIMARY KEY,
    balance NUMERIC(19, 4) NOT NULL DEFAULT 0,
    currency VARCHAR(3) NOT NULL,
    last_offset BIGINT NOT NULL DEFAULT 0,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    version BIGINT NOT NULL DEFAULT 0
);

CREATE INDEX idx_balance_updated ON account_balances(updated_at);
CREATE INDEX idx_balance_currency ON account_balances(currency);

-- ============================================================================
-- SAGA STATE TRACKING
-- Tracks distributed transaction state for choreography-based SAGA
-- ============================================================================
CREATE TABLE IF NOT EXISTS saga_state (
    saga_id UUID PRIMARY KEY,
    idempotency_key VARCHAR(255) NOT NULL UNIQUE,
    transaction_id UUID,
    state VARCHAR(50) NOT NULL,
    steps_completed JSONB NOT NULL DEFAULT '[]',
    compensation_required BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,
    
    CONSTRAINT fk_saga_idempotency FOREIGN KEY (idempotency_key)
        REFERENCES idempotency_store(idempotency_key)
);

CREATE INDEX idx_saga_state ON saga_state(state);
CREATE INDEX idx_saga_created ON saga_state(created_at);

-- ============================================================================
-- COMPENSATION LOG
-- Tracks compensating transactions for failed SAGAs
-- ============================================================================
CREATE TABLE IF NOT EXISTS compensation_log (
    id BIGSERIAL PRIMARY KEY,
    saga_id UUID NOT NULL,
    transaction_id UUID NOT NULL,
    compensation_type VARCHAR(100) NOT NULL,
    original_entry_offset BIGINT,
    compensating_entry_offset BIGINT,
    status VARCHAR(50) NOT NULL,
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,
    
    CONSTRAINT fk_compensation_saga FOREIGN KEY (saga_id)
        REFERENCES saga_state(saga_id)
);

CREATE INDEX idx_compensation_saga ON compensation_log(saga_id);
CREATE INDEX idx_compensation_transaction ON compensation_log(transaction_id);
CREATE INDEX idx_compensation_status ON compensation_log(status);

-- ============================================================================
-- FUNCTIONS
-- ============================================================================

-- Function to calculate account balance from journal
CREATE OR REPLACE FUNCTION calculate_balance(p_account_id VARCHAR(100))
RETURNS NUMERIC AS $$
DECLARE
    v_balance NUMERIC;
BEGIN
    SELECT 
        COALESCE(SUM(CASE WHEN entry_type = 'CREDIT' THEN amount ELSE 0 END), 0) -
        COALESCE(SUM(CASE WHEN entry_type = 'DEBIT' THEN amount ELSE 0 END), 0)
    INTO v_balance
    FROM ledger_journal
    WHERE account_id = p_account_id;
    
    RETURN COALESCE(v_balance, 0);
END;
$$ LANGUAGE plpgsql;

-- Function to verify double-entry balance
CREATE OR REPLACE FUNCTION verify_double_entry_balance(p_transaction_id UUID)
RETURNS BOOLEAN AS $$
DECLARE
    v_balance NUMERIC;
BEGIN
    SELECT 
        SUM(CASE WHEN entry_type = 'DEBIT' THEN amount ELSE -amount END)
    INTO v_balance
    FROM ledger_journal
    WHERE transaction_id = p_transaction_id;
    
    -- For double-entry, debits must equal credits (balance = 0)
    RETURN COALESCE(v_balance, 0) = 0;
END;
$$ LANGUAGE plpgsql;

-- ============================================================================
-- SAMPLE DATA for testing
-- ============================================================================

-- Insert sample accounts
INSERT INTO account_balances (account_id, balance, currency, last_offset, version)
VALUES 
    ('ACC001', 1000.00, 'USD', 0, 0),
    ('ACC002', 500.00, 'USD', 0, 0),
    ('ACC003', 2000.00, 'EUR', 0, 0)
ON CONFLICT (account_id) DO NOTHING;

-- ============================================================================
-- GRANTS (adjust based on your security requirements)
-- ============================================================================

-- Grant permissions to application user
-- CREATE USER ledger_app WITH PASSWORD 'change_me_in_production';
-- GRANT CONNECT ON DATABASE ledger_db TO ledger_app;
-- GRANT USAGE ON SCHEMA public TO ledger_app;
-- GRANT SELECT, INSERT ON ALL TABLES IN SCHEMA public TO ledger_app;
-- GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO ledger_app;

-- ============================================================================
-- PUBLICATION for Debezium CDC
-- ============================================================================

-- Create publication for ledger_journal table
-- This enables Debezium to capture changes
CREATE PUBLICATION ledger_publication FOR TABLE ledger_journal;

-- Verify publication
-- SELECT * FROM pg_publication;
-- SELECT * FROM pg_publication_tables WHERE pubname = 'ledger_publication';

COMMENT ON TABLE ledger_journal IS 'Immutable append-only journal of all financial transactions using double-entry bookkeeping';
COMMENT ON TABLE idempotency_store IS 'Ensures exactly-once processing of payment commands';
COMMENT ON TABLE account_balances IS 'Materialized view of current account balances, updated via CDC';
COMMENT ON TABLE saga_state IS 'Tracks state of distributed SAGA transactions';
COMMENT ON TABLE compensation_log IS 'Audit log of compensating transactions for failed SAGAs';

# Payment Platform Architecture

## System Overview

```
┌─────────────┐
│   Client    │
└──────┬──────┘
       │ HTTP POST /transfer
       ▼
┌─────────────────────────────────────────────────────────────────┐
│                       Payments API                               │
│  ┌────────────────────────────────────────────────────────┐    │
│  │  REST Controller → PaymentCommandService               │    │
│  │  • Validation                                          │    │
│  │  • Generate transaction_id                             │    │
│  │  • Calculate request_hash                              │    │
│  │  • Publish to Kafka                                    │    │
│  └─────────────────────┬──────────────────────────────────┘    │
└────────────────────────┼────────────────────────────────────────┘
                         │
                         ▼
              ┌──────────────────────┐
              │   Kafka Topic        │
              │ payments.transfer.   │
              │      command         │
              └──────────┬───────────┘
                         │
                         ▼
┌────────────────────────────────────────────────────────────────┐
│                    Ledger Service                               │
│  ┌────────────────────────────────────────────────────────┐   │
│  │  TransferCommandConsumer                               │   │
│  │    ↓                                                    │   │
│  │  IdempotencyService (check duplicate)                  │   │
│  │    ↓                                                    │   │
│  │  JournalWriterService                                  │   │
│  │    • SERIALIZABLE isolation                            │   │
│  │    • Retry on conflict                                 │   │
│  │    • Gap-free offset via sequence                      │   │
│  │    • Double-entry bookkeeping                          │   │
│  │    ↓                                                    │   │
│  │  PostgreSQL: ledger_journal                            │   │
│  │    ↓                                                    │   │
│  │  Publish: ledger.posted event                          │   │
│  └────────────────────────────────────────────────────────┘   │
└────────────────────────┬───────────────────────────────────────┘
                         │
                         │ WAL (Write-Ahead Log)
                         ▼
              ┌──────────────────────┐
              │   Debezium CDC       │
              │  (PostgreSQL         │
              │   Connector)         │
              └──────────┬───────────┘
                         │
                         ▼
              ┌──────────────────────┐
              │   Kafka Topic        │
              │  ledger.public.      │
              │  ledger_journal      │
              └──────────┬───────────┘
                         │
                         ▼
┌────────────────────────────────────────────────────────────────┐
│              Balance Projection Service                         │
│  ┌────────────────────────────────────────────────────────┐   │
│  │  JournalCdcConsumer                                    │   │
│  │    ↓                                                    │   │
│  │  BalanceProjectionService                              │   │
│  │    • Parse CDC event                                   │   │
│  │    • Calculate balance delta                           │   │
│  │    • Optimistic locking (version)                      │   │
│  │    • Idempotency via offset tracking                   │   │
│  │    ↓                                                    │   │
│  │  PostgreSQL: account_balances                          │   │
│  └────────────────────────────────────────────────────────┘   │
└────────────────────────────────────────────────────────────────┘
```

## SAGA Flow (Choreography-Based)

### Happy Path
```
1. Client → POST /transfer
2. Payments API → Kafka: payments.transfer.command
3. Ledger Service consumes command
4. Check idempotency (if exists, return cached)
5. Register idempotency key
6. Write to ledger_journal (SERIALIZABLE)
   - DEBIT from_account
   - CREDIT to_account
7. Publish: ledger.posted event
8. Debezium captures WAL → Kafka CDC topic
9. Balance Projection consumes CDC
10. Update account_balances (optimistic lock)
11. Transaction complete ✓
```

### Failure & Compensation
```
1. Client → POST /transfer
2. Payments API → Kafka: payments.transfer.command
3. Ledger Service processes
4. Business validation fails (e.g., insufficient funds)
5. Publish: ledger.compensation.request
6. CompensationRequestConsumer receives event
7. SagaCompensationService creates reverse entries:
   - DEBIT to_account (reverse of original CREDIT)
   - CREDIT from_account (reverse of original DEBIT)
8. Log to compensation_log table
9. Publish: ledger.compensation event
10. Transaction compensated ✓
```

## Key Concepts

### 1. Double-Entry Bookkeeping
Every transaction creates TWO journal entries:
```sql
-- Transfer $100 from ACC001 to ACC002
INSERT ledger_journal (account_id, entry_type, amount)
VALUES 
  ('ACC001', 'DEBIT',  100.00),  -- Decrease ACC001
  ('ACC002', 'CREDIT', 100.00);  -- Increase ACC002
```

Balance calculation:
```
balance = SUM(CREDIT) - SUM(DEBIT)
```

### 2. Idempotency
- Client provides `idempotency_key`
- Service calculates `request_hash` from request payload
- Store in `idempotency_store` before processing
- If duplicate detected, return cached response

### 3. Gap-Free Offset
- Uses PostgreSQL sequence: `ledger_offset_seq`
- SERIALIZABLE isolation prevents gaps
- Enables ordered replay and auditing

### 4. SERIALIZABLE Isolation
```java
@Transactional(isolation = Isolation.SERIALIZABLE)
public void writeJournalEntry() {
    // Guaranteed sequential consistency
    // No phantom reads
    // Retry on conflict
}
```

### 5. Change Data Capture (CDC)
- Debezium reads PostgreSQL WAL
- Publishes changes to Kafka
- Balance Projection subscribes to CDC events
- Eventually consistent balances

## Data Model

### ledger_journal
```sql
CREATE TABLE ledger_journal (
    offset BIGINT PRIMARY KEY,           -- Gap-free sequence
    transaction_id UUID NOT NULL,
    idempotency_key VARCHAR(255),
    request_hash VARCHAR(64),
    account_id VARCHAR(100) NOT NULL,
    entry_type VARCHAR(10) NOT NULL,     -- DEBIT or CREDIT
    amount NUMERIC(19, 4) NOT NULL,
    currency VARCHAR(3) NOT NULL,
    description TEXT,
    metadata JSONB,
    created_at TIMESTAMPTZ
);
```

### idempotency_store
```sql
CREATE TABLE idempotency_store (
    idempotency_key VARCHAR(255) PRIMARY KEY,
    request_hash VARCHAR(64) NOT NULL,
    response_json JSONB NOT NULL,
    status VARCHAR(50) NOT NULL,
    created_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ
);
```

### account_balances
```sql
CREATE TABLE account_balances (
    account_id VARCHAR(100) PRIMARY KEY,
    balance NUMERIC(19, 4) NOT NULL,
    currency VARCHAR(3) NOT NULL,
    last_offset BIGINT NOT NULL,         -- For idempotency
    updated_at TIMESTAMPTZ,
    version BIGINT NOT NULL              -- Optimistic locking
);
```

### saga_state
```sql
CREATE TABLE saga_state (
    saga_id UUID PRIMARY KEY,
    idempotency_key VARCHAR(255) UNIQUE,
    transaction_id UUID,
    state VARCHAR(50) NOT NULL,
    compensation_required BOOLEAN,
    created_at TIMESTAMPTZ,
    completed_at TIMESTAMPTZ
);
```

### compensation_log
```sql
CREATE TABLE compensation_log (
    id BIGSERIAL PRIMARY KEY,
    saga_id UUID NOT NULL,
    transaction_id UUID NOT NULL,
    compensation_type VARCHAR(100),
    original_entry_offset BIGINT,
    compensating_entry_offset BIGINT,
    status VARCHAR(50),
    created_at TIMESTAMPTZ
);
```

## Kafka Topics

| Topic | Producer | Consumer | Purpose |
|-------|----------|----------|---------|
| `payments.transfer.command` | Payments API | Ledger Service | Payment commands |
| `ledger.posted` | Ledger Service | (optional consumers) | Successful posts |
| `ledger.public.ledger_journal` | Debezium | Balance Projection | CDC events |
| `ledger.compensation.request` | Any service | Ledger Service | Compensation requests |
| `ledger.compensation` | Ledger Service | Any service | Compensation results |

## Consistency Guarantees

1. **Strong Consistency**: Ledger journal (SERIALIZABLE)
2. **Eventual Consistency**: Account balances (via CDC)
3. **Exactly-Once Semantics**: Idempotency keys
4. **Ordering**: Gap-free offsets + Kafka partitioning
5. **Durability**: PostgreSQL WAL + Kafka replication

## Monitoring

- **Prometheus**: Scrapes `/actuator/prometheus` from all services
- **Grafana**: Visualizes metrics
- **Kafka UI**: Monitor topics, consumers, lag
- **Actuator**: Health checks, metrics

Key metrics:
- `ledger.journal.entries`: Total entries written
- `ledger.idempotency.hits`: Duplicate requests caught
- `ledger.retries`: Serialization conflicts
- `balance.updates`: Balance projections
- `saga.compensations`: Compensation transactions

# SAGA Flow - Sequence Diagrams

## Happy Path: Successful Transfer

```
┌────────┐   ┌────────────┐   ┌───────┐   ┌──────────────┐   ┌───────────┐   ┌─────────────────┐
│ Client │   │ Payments   │   │ Kafka │   │   Ledger     │   │PostgreSQL │   │    Balance      │
│        │   │    API     │   │       │   │   Service    │   │           │   │   Projection    │
└───┬────┘   └─────┬──────┘   └───┬───┘   └──────┬───────┘   └─────┬─────┘   └────────┬────────┘
    │              │              │              │                 │                   │
    │ POST /transfer              │              │                 │                   │
    │─────────────>│              │              │                 │                   │
    │              │              │              │                 │                   │
    │              │ Validate     │              │                 │                   │
    │              │ Generate IDs │              │                 │                   │
    │              │ Hash request │              │                 │                   │
    │              │              │              │                 │                   │
    │              │ Publish command             │                 │                   │
    │              │──────────────>│              │                 │                   │
    │              │              │              │                 │                   │
    │ 202 ACCEPTED │              │              │                 │                   │
    │<─────────────│              │              │                 │                   │
    │              │              │              │                 │                   │
    │              │              │ Consume      │                 │                   │
    │              │              │─────────────>│                 │                   │
    │              │              │              │                 │                   │
    │              │              │              │ Check idempotency│                  │
    │              │              │              │──────────────────>│                  │
    │              │              │              │                 │                   │
    │              │              │              │ Register key    │                   │
    │              │              │              │──────────────────>│                  │
    │              │              │              │                 │                   │
    │              │              │              │ BEGIN TX (SERIALIZABLE)              │
    │              │              │              │──────────────────>│                  │
    │              │              │              │                 │                   │
    │              │              │              │ INSERT DEBIT    │                   │
    │              │              │              │──────────────────>│                  │
    │              │              │              │                 │                   │
    │              │              │              │ INSERT CREDIT   │                   │
    │              │              │              │──────────────────>│                  │
    │              │              │              │                 │                   │
    │              │              │              │ COMMIT          │                   │
    │              │              │              │──────────────────>│                  │
    │              │              │              │                 │                   │
    │              │              │              │ Update idempotency                  │
    │              │              │              │──────────────────>│                  │
    │              │              │              │                 │                   │
    │              │              │              │ Publish event   │                   │
    │              │              │<─────────────│                 │                   │
    │              │              │              │                 │                   │
    │              │              │              │                 │ WAL → Debezium    │
    │              │              │              │                 │──────────────────>│
    │              │              │              │                 │                   │
    │              │              │ CDC event    │                 │                   │
    │              │              │──────────────────────────────────────────────────>│
    │              │              │              │                 │                   │
    │              │              │              │                 │ Update balance    │
    │              │              │              │                 │<──────────────────│
    │              │              │              │                 │                   │
    │              │              │              │                 │ (optimistic lock) │
    │              │              │              │                 │<──────────────────│
    │              │              │              │                 │                   │
```

## Compensation Flow: Failed Transfer

```
┌────────┐   ┌───────────────┐   ┌───────┐   ┌──────────────┐   ┌───────────┐   ┌─────────────┐
│ Client │   │    Ledger     │   │ Kafka │   │ Compensation │   │PostgreSQL │   │    SAGA     │
│        │   │   Service     │   │       │   │   Service    │   │           │   │   State     │
└───┬────┘   └───────┬───────┘   └───┬───┘   └──────┬───────┘   └─────┬─────┘   └──────┬──────┘
    │                │               │              │                 │                │
    │ Business validation fails      │              │                 │                │
    │                │               │              │                 │                │
    │                │ Publish compensation request │                 │                │
    │                │───────────────>│              │                 │                │
    │                │               │              │                 │                │
    │                │               │ Consume      │                 │                │
    │                │               │─────────────>│                 │                │
    │                │               │              │                 │                │
    │                │               │              │ Register SAGA   │                │
    │                │               │              │──────────────────────────────────>│
    │                │               │              │                 │                │
    │                │               │              │ Check if compensated              │
    │                │               │              │─────────────────>│                │
    │                │               │              │                 │                │
    │                │               │              │ BEGIN TX (SERIALIZABLE)           │
    │                │               │              │─────────────────>│                │
    │                │               │              │                 │                │
    │                │               │              │ INSERT REVERSE  │                │
    │                │               │              │ DEBIT (toAccount)                 │
    │                │               │              │─────────────────>│                │
    │                │               │              │                 │                │
    │                │               │              │ INSERT REVERSE  │                │
    │                │               │              │ CREDIT (fromAccount)              │
    │                │               │              │─────────────────>│                │
    │                │               │              │                 │                │
    │                │               │              │ Log compensation│                │
    │                │               │              │─────────────────>│                │
    │                │               │              │                 │                │
    │                │               │              │ COMMIT          │                │
    │                │               │              │─────────────────>│                │
    │                │               │              │                 │                │
    │                │               │              │ Update SAGA state                │
    │                │               │              │──────────────────────────────────>│
    │                │               │              │                 │                │
    │                │               │              │ Publish compensation event       │
    │                │               │<─────────────│                 │                │
    │                │               │              │                 │                │
```

## Key Points

### Idempotency Protection
```
┌──────────────────┐
│ Check idempotency│
│      store       │
└────────┬─────────┘
         │
         ▼
    ┌────────┐
    │ Exists?│
    └───┬────┘
        │
    ┌───▼────┐        ┌─────────┐
    │  YES   │───────>│ Return  │
    │        │        │ cached  │
    └────────┘        └─────────┘
        │
    ┌───▼────┐        ┌─────────┐
    │   NO   │───────>│ Process │
    │        │        │ command │
    └────────┘        └─────────┘
```

### Retry Logic (SERIALIZABLE)
```
┌───────────────┐
│ Try insert    │
│  (attempt 1)  │
└───────┬───────┘
        │
    ┌───▼────────┐
    │ Serialization│
    │  conflict?  │
    └───┬────────┘
        │
    ┌───▼─────┐       ┌──────────┐
    │   YES   │──────>│ Retry    │
    │         │       │ (attempt 2)│
    └─────────┘       └─────┬────┘
        │                   │
    ┌───▼─────┐            │
    │   NO    │            │
    │ Success │◄───────────┘
    └─────────┘
         │
    Max 3 attempts
```

### Balance Projection
```
┌──────────────┐
│ CDC Event    │
└──────┬───────┘
       │
   ┌───▼────────────┐
   │ Check offset   │
   │ vs last_offset │
   └───┬────────────┘
       │
   ┌───▼─────┐      ┌──────────┐
   │ Already │─────>│  Skip    │
   │processed?│      └──────────┘
   └───┬──────┘
       │
   ┌───▼──────────┐
   │ Calculate    │
   │ balance delta│
   └───┬──────────┘
       │
   ┌───▼──────────┐
   │ Update with  │
   │ optimistic   │
   │ lock (version)│
   └──────────────┘
```

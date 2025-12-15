# 🏗️ Часть 2: Архитектура и Компоненты

[← Назад к оглавлению](./COMPLETE_GUIDE_INDEX.md)

---

## 📋 Содержание

1. [Общая архитектура](#общая-архитектура)
2. [Микросервисы](#микросервисы)
3. [Инфраструктурные компоненты](#инфраструктурные-компоненты)
4. [База данных](#база-данных)
5. [Kafka топики](#kafka-топики)
6. [Взаимодействие компонентов](#взаимодействие-компонентов)

---

## 1. Общая архитектура

### Диаграмма высокого уровня

```
┌─────────────────────────────────────────────────────────────────┐
│                         CLIENT                                   │
└──────────────────────────┬──────────────────────────────────────┘
                           │ HTTP POST /api/v1/payments/transfer
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│                    PAYMENTS API (8081)                           │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐          │
│  │ Rate Limiter │  │Circuit Breaker│ │  Bulkhead    │          │
│  └──────────────┘  └──────────────┘  └──────────────┘          │
│  - Validates request                                             │
│  - Checks idempotency (Redis)                                    │
│  - Publishes to Kafka                                            │
└──────────────────────────┬──────────────────────────────────────┘
                           │ Kafka: payments.transfer.command
                           ▼
┌─────────────────────────────────────────────────────────────────┐
│                    LEDGER SERVICE (8082)                         │
│  - Consumes commands                                             │
│  - Double-entry bookkeeping                                      │
│  - SERIALIZABLE transactions                                     │
│  - Writes to PostgreSQL                                          │
└──────────────┬───────────────────────┬──────────────────────────┘
               │                       │
               │ Success              │ Error
               ▼                       ▼
    Kafka: ledger.posted    Kafka: ledger.compensation.request
               │                       │
               │                       └──> [Compensation Handler]
               │
               ▼
    ┌──────────────────┐
    │    DEBEZIUM      │ (Change Data Capture)
    │  PostgreSQL CDC  │
    └────────┬─────────┘
             │ Kafka: dbserver1.public.journal_entries
             ▼
┌─────────────────────────────────────────────────────────────────┐
│               BALANCE PROJECTION (8083)                          │
│  - Consumes CDC events                                           │
│  - Updates read model                                            │
│  - Serves balance queries (GET /api/v1/balance/{id})            │
└─────────────────────────────────────────────────────────────────┘
```

### Ключевые принципы

1. **Event-Driven Architecture**
   - Сервисы взаимодействуют через события в Kafka
   - Асинхронная обработка
   - Слабая связанность (loose coupling)

2. **CQRS (Command Query Responsibility Segregation)**
   - **Command side:** Payments API + Ledger Service
   - **Query side:** Balance Projection
   - Разделение записи и чтения

3. **Event Sourcing (частично)**
   - Журнал транзакций (`journal_entries`) - source of truth
   - Балансы восстанавливаются из журнала

4. **SAGA Pattern**
   - Choreography-based SAGA
   - Каждый сервис публикует события
   - Компенсация при ошибках

---

## 2. Микросервисы

### 2.1 Payments API

**Назначение:** Входная точка для клиентов

**Технологии:**
- Spring Boot 3.x
- Spring Web (REST API)
- Spring Kafka
- Redis (идемпотентность)
- Resilience4j (rate limiter, circuit breaker)

**Порт:** 8081

**Endpoints:**

| Method | Path | Описание |
|--------|------|----------|
| POST | `/api/v1/payments/transfer` | Создать перевод |
| GET | `/actuator/health` | Health check |
| GET | `/actuator/prometheus` | Метрики |

**Основные обязанности:**

1. **Валидация запроса**
   ```java
   @Valid TransferRequest:
   - from_account: not null, regex pattern
   - to_account: not null, regex pattern
   - amount: positive, max 2 decimal places
   - currency: enum (USD, EUR, etc.)
   - idempotency_key: UUID format
   ```

2. **Проверка идемпотентности**
   ```java
   String key = request.getIdempotencyKey();
   if (redisTemplate.hasKey(key)) {
       return cachedResponse; // Already processed
   }
   ```

3. **Rate Limiting**
   ```yaml
   resilience4j:
     ratelimiter:
       instances:
         paymentLimiter:
           limit-for-period: 100
           limit-refresh-period: 1s
   ```

4. **Публикация команды**
   ```java
   TransferCommand command = TransferCommand.builder()
       .transactionId(UUID.randomUUID())
       .idempotencyKey(request.getIdempotencyKey())
       .fromAccount(request.getFromAccount())
       .toAccount(request.getToAccount())
       .amount(request.getAmount())
       .currency(request.getCurrency())
       .build();
   
   kafkaTemplate.send("payments.transfer.command", command);
   ```

**Защитные механизмы:**

- ✅ **Rate Limiter** - max 100 req/sec
- ✅ **Circuit Breaker** - при ошибках Kafka
- ✅ **Bulkhead** - изоляция потоков
- ✅ **Timeout** - 5 секунд на Kafka publish

---

### 2.2 Ledger Service

**Назначение:** Журнал транзакций (ledger of record)

**Технологии:**
- Spring Boot 3.x
- Spring Kafka
- Spring Data JPA
- PostgreSQL
- Jackson (JSON)

**Порт:** 8082

**Основные обязанности:**

1. **Потребление команд**
   ```java
   @KafkaListener(topics = "payments.transfer.command")
   public void handleTransferCommand(TransferCommand command) {
       processTransfer(command);
   }
   ```

2. **Double-Entry Bookkeeping**
   ```java
   @Transactional(isolation = SERIALIZABLE)
   public void processTransfer(TransferCommand cmd) {
       // DEBIT entry (списание)
       JournalEntry debit = JournalEntry.builder()
           .transactionId(cmd.getTransactionId())
           .accountId(cmd.getFromAccount())
           .entryType(EntryType.DEBIT)
           .amount(cmd.getAmount())
           .description("Transfer to " + cmd.getToAccount())
           .build();
       
       // CREDIT entry (зачисление)
       JournalEntry credit = JournalEntry.builder()
           .transactionId(cmd.getTransactionId())
           .accountId(cmd.getToAccount())
           .entryType(EntryType.CREDIT)
           .amount(cmd.getAmount())
           .description("Transfer from " + cmd.getFromAccount())
           .build();
       
       journalRepository.save(debit);
       journalRepository.save(credit);
   }
   ```

3. **Публикация успеха**
   ```java
   LedgerPostedEvent event = LedgerPostedEvent.builder()
       .transactionId(cmd.getTransactionId())
       .status("POSTED")
       .timestamp(Instant.now())
       .build();
   
   kafkaTemplate.send("ledger.posted", event);
   ```

4. **Обработка ошибок**
   ```java
   catch (InsufficientFundsException e) {
       CompensationRequest compensation = CompensationRequest.builder()
           .transactionId(cmd.getTransactionId())
           .reason("INSUFFICIENT_FUNDS")
           .build();
       
       kafkaTemplate.send("ledger.compensation.request", compensation);
   }
   ```

**Гарантии:**

- ✅ **ACID транзакции** - SERIALIZABLE isolation
- ✅ **Exactly-once** - Kafka transactional producer
- ✅ **Идемпотентность** - проверка `idempotency_key`
- ✅ **Immutable ledger** - записи никогда не удаляются

---

### 2.3 Balance Projection

**Назначение:** Read Model для балансов (CQRS)

**Технологии:**
- Spring Boot 3.x
- Spring Kafka
- Spring Data JPA
- PostgreSQL

**Порт:** 8083

**Endpoints:**

| Method | Path | Описание |
|--------|------|----------|
| GET | `/api/v1/balance/{accountId}` | Получить баланс |
| GET | `/actuator/health` | Health check |

**Основные обязанности:**

1. **Потребление CDC событий**
   ```java
   @KafkaListener(topics = "dbserver1.public.journal_entries")
   public void handleJournalEntryChange(ChangeEvent event) {
       if (event.getOp() == "c") { // CREATE
           updateBalance(event.getAfter());
       }
   }
   ```

2. **Обновление балансов**
   ```java
   @Transactional
   public void updateBalance(JournalEntry entry) {
       AccountBalance balance = balanceRepository
           .findByAccountId(entry.getAccountId())
           .orElseGet(() -> new AccountBalance(entry.getAccountId()));
       
       if (entry.getEntryType() == EntryType.DEBIT) {
           balance.setBalance(balance.getBalance().subtract(entry.getAmount()));
       } else {
           balance.setBalance(balance.getBalance().add(entry.getAmount()));
       }
       
       balance.setVersion(balance.getVersion() + 1);
       balanceRepository.save(balance);
   }
   ```

3. **Сервинг запросов**
   ```java
   @GetMapping("/api/v1/balance/{accountId}")
   public BalanceResponse getBalance(@PathVariable String accountId) {
       AccountBalance balance = balanceRepository
           .findByAccountId(accountId)
           .orElseThrow(() -> new AccountNotFoundException(accountId));
       
       return BalanceResponse.builder()
           .accountId(balance.getAccountId())
           .balance(balance.getBalance())
           .currency(balance.getCurrency())
           .lastUpdated(balance.getUpdatedAt())
           .build();
   }
   ```

**Оптимизации:**

- ✅ **Separate database** (можно вынести в отдельную БД для read scaling)
- ✅ **Optimistic locking** - версионирование через `version` поле
- ✅ **Caching** - можно добавить Redis кеш для hot accounts

---

## 3. Инфраструктурные компоненты

### 3.1 PostgreSQL

**Назначение:** Реляционная база данных

**Версия:** 15

**Используется для:**
- Журнал транзакций (`journal_entries`)
- Балансы счетов (`account_balances`)
- Идемпотентность (`idempotency_records`)
- Метаданные транзакций (`transactions`)

**Конфигурация:**

```yaml
postgresql:
  max_connections: 100
  shared_buffers: 256MB
  effective_cache_size: 1GB
  wal_level: logical  # Для Debezium CDC
```

**Важные настройки для CDC:**

```sql
-- Включить logical replication
ALTER SYSTEM SET wal_level = 'logical';

-- Создать publication для Debezium
CREATE PUBLICATION dbz_publication FOR ALL TABLES;
```

---

### 3.2 Apache Kafka

**Назначение:** Event streaming platform

**Версия:** 3.5+

**Топики:**

| Топик | Producers | Consumers | Назначение |
|-------|-----------|-----------|------------|
| `payments.transfer.command` | Payments API | Ledger Service | Команды на перевод |
| `ledger.posted` | Ledger Service | Analytics | События успешных транзакций |
| `ledger.compensation.request` | Ledger Service | Compensation Service | Запросы на откат |
| `dbserver1.public.journal_entries` | Debezium | Balance Projection | CDC события |

**Конфигурация:**

```yaml
kafka:
  bootstrap-servers: kafka:9092
  auto-offset-reset: earliest
  enable-idempotence: true
  acks: all
  retries: 3
  max-in-flight-requests-per-connection: 1
```

**Гарантии:**

- ✅ **At-least-once delivery** (минимум)
- ✅ **Exactly-once** (с transactional producer)
- ✅ **Ordering** (per partition)

---

### 3.3 Debezium

**Назначение:** Change Data Capture (CDC)

**Версия:** 2.4+

**Connector:** PostgreSQL

**Конфигурация:**

```json
{
  "name": "ledger-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "ledger_user",
    "database.password": "ledger_pass",
    "database.dbname": "ledger_db",
    "database.server.name": "dbserver1",
    "table.include.list": "public.journal_entries",
    "plugin.name": "pgoutput",
    "publication.name": "dbz_publication"
  }
}
```

**Как работает:**

1. Debezium читает PostgreSQL WAL (Write-Ahead Log)
2. Превращает изменения в события Kafka
3. Публикует в топик `dbserver1.public.journal_entries`
4. Balance Projection потребляет эти события

**Формат события:**

```json
{
  "op": "c",  // c=create, u=update, d=delete
  "before": null,
  "after": {
    "id": "123",
    "transaction_id": "uuid-here",
    "account_id": "ACC001",
    "entry_type": "DEBIT",
    "amount": 100.00,
    "created_at": 1638360000000
  },
  "source": {
    "version": "2.4.0",
    "connector": "postgresql",
    "name": "dbserver1",
    "ts_ms": 1638360000000,
    "snapshot": "false",
    "db": "ledger_db",
    "schema": "public",
    "table": "journal_entries",
    "txId": 12345,
    "lsn": 67890
  }
}
```

---

### 3.4 Redis

**Назначение:** In-memory кеш для идемпотентности

**Версия:** 7+

**Используется для:**

1. **Идемпотентность ключи**
   ```
   idempotency:{idempotency_key} -> transaction_id
   TTL: 24 hours
   ```

2. **Rate limiter state**
   ```
   ratelimiter:{client_id}:window:{timestamp} -> count
   TTL: 1 minute
   ```

**Конфигурация:**

```yaml
spring:
  redis:
    host: redis
    port: 6379
    timeout: 2000ms
    lettuce:
      pool:
        max-active: 8
        max-idle: 8
        min-idle: 0
```

---

### 3.5 Prometheus + Grafana

**Prometheus:** Сбор метрик

**Grafana:** Визуализация

**Метрики:**

- JVM (heap, GC, threads)
- HTTP requests (rate, latency, errors)
- Kafka (lag, throughput)
- HikariCP (connections, wait time)
- Business metrics (transfers/sec, total volume)

**Dashboards:** См. [Часть 5: Мониторинг](./05_MONITORING_AND_OPTIMIZATION.md)

---

## 4. База данных

### Схема таблиц

#### 4.1 journal_entries (Журнал транзакций)

```sql
CREATE TABLE journal_entries (
    id BIGSERIAL PRIMARY KEY,
    transaction_id UUID NOT NULL,
    idempotency_key VARCHAR(255) NOT NULL,
    account_id VARCHAR(100) NOT NULL,
    entry_type VARCHAR(10) NOT NULL,  -- DEBIT or CREDIT
    amount DECIMAL(19,2) NOT NULL,
    currency VARCHAR(3) NOT NULL,
    description TEXT,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    
    CONSTRAINT journal_entries_uk UNIQUE (transaction_id, account_id, entry_type),
    CONSTRAINT journal_entries_amount_positive CHECK (amount > 0)
);

CREATE INDEX idx_journal_transaction_id ON journal_entries(transaction_id);
CREATE INDEX idx_journal_account_id ON journal_entries(account_id);
CREATE INDEX idx_journal_idempotency_key ON journal_entries(idempotency_key);
CREATE INDEX idx_journal_created_at ON journal_entries(created_at);
```

**Пример данных:**

```
id | transaction_id | account_id | entry_type | amount | description
---|----------------|------------|------------|--------|-------------
1  | uuid-123...    | ACC001     | DEBIT      | 100.00 | Transfer to ACC002
2  | uuid-123...    | ACC002     | CREDIT     | 100.00 | Transfer from ACC001
```

**Важно:**
- ✅ Таблица **append-only** (никогда не UPDATE/DELETE)
- ✅ Каждая транзакция = минимум 2 записи (DEBIT + CREDIT)
- ✅ Сумма всех DEBIT = Сумма всех CREDIT (accounting equation)

---

#### 4.2 account_balances (Балансы счетов)

```sql
CREATE TABLE account_balances (
    id BIGSERIAL PRIMARY KEY,
    account_id VARCHAR(100) NOT NULL UNIQUE,
    balance DECIMAL(19,2) NOT NULL DEFAULT 0,
    currency VARCHAR(3) NOT NULL,
    version BIGINT NOT NULL DEFAULT 0,  -- Optimistic locking
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    
    CONSTRAINT account_balances_balance_check CHECK (balance >= 0)
);

CREATE INDEX idx_account_balances_account_id ON account_balances(account_id);
```

**Пример данных:**

```
id | account_id | balance | currency | version | updated_at
---|------------|---------|----------|---------|------------
1  | ACC001     | 900.00  | USD      | 5       | 2025-12-10 10:30:45
2  | ACC002     | 600.00  | USD      | 3       | 2025-12-10 10:30:45
```

**Важно:**
- ✅ `version` используется для optimistic locking
- ✅ `CHECK (balance >= 0)` предотвращает отрицательный баланс
- ✅ Обновляется через CDC события (не напрямую)

---

#### 4.3 idempotency_records

```sql
CREATE TABLE idempotency_records (
    id BIGSERIAL PRIMARY KEY,
    idempotency_key VARCHAR(255) NOT NULL UNIQUE,
    transaction_id UUID NOT NULL,
    status VARCHAR(50) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMP NOT NULL
);

CREATE INDEX idx_idempotency_key ON idempotency_records(idempotency_key);
CREATE INDEX idx_idempotency_expires_at ON idempotency_records(expires_at);
```

---

#### 4.4 transactions (Метаданные)

```sql
CREATE TABLE transactions (
    id BIGSERIAL PRIMARY KEY,
    transaction_id UUID NOT NULL UNIQUE,
    idempotency_key VARCHAR(255) NOT NULL,
    from_account VARCHAR(100) NOT NULL,
    to_account VARCHAR(100) NOT NULL,
    amount DECIMAL(19,2) NOT NULL,
    currency VARCHAR(3) NOT NULL,
    status VARCHAR(50) NOT NULL,
    compensation_executed BOOLEAN DEFAULT FALSE,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_transactions_transaction_id ON transactions(transaction_id);
CREATE INDEX idx_transactions_idempotency_key ON transactions(idempotency_key);
CREATE INDEX idx_transactions_status ON transactions(status);
```

---

## 5. Kafka топики

### Детальное описание топиков

#### 5.1 payments.transfer.command

**Producer:** Payments API  
**Consumer:** Ledger Service

**Формат сообщения:**

```json
{
  "transaction_id": "123e4567-e89b-12d3-a456-426614174000",
  "idempotency_key": "client-request-001",
  "from_account": "ACC001",
  "to_account": "ACC002",
  "amount": 100.00,
  "currency": "USD",
  "description": "Payment for invoice #123",
  "timestamp": "2025-12-10T10:30:45.123Z"
}
```

**Конфигурация:**

```
partitions: 3
replication-factor: 3 (для production)
retention: 7 days
```

---

#### 5.2 ledger.posted

**Producer:** Ledger Service  
**Consumer:** Analytics, Notifications, etc.

**Формат:**

```json
{
  "transaction_id": "123e4567-e89b-12d3-a456-426614174000",
  "status": "POSTED",
  "journal_entry_ids": [1, 2],
  "timestamp": "2025-12-10T10:30:45.456Z"
}
```

---

#### 5.3 ledger.compensation.request

**Producer:** Ledger Service  
**Consumer:** Compensation Service (или тот же Ledger Service)

**Формат:**

```json
{
  "transaction_id": "123e4567-e89b-12d3-a456-426614174000",
  "reason": "INSUFFICIENT_FUNDS",
  "error_details": "Account ACC001 balance: 50.00, required: 100.00",
  "timestamp": "2025-12-10T10:30:45.789Z"
}
```

---

#### 5.4 dbserver1.public.journal_entries

**Producer:** Debezium  
**Consumer:** Balance Projection

**Формат:** См. раздел Debezium выше

---

## 6. Взаимодействие компонентов

### Сценарий 1: Успешный перевод

```
1. Client → Payments API
   POST /api/v1/payments/transfer
   
2. Payments API → Redis
   Check idempotency_key
   
3. Payments API → Kafka
   Publish: payments.transfer.command
   
4. Payments API → Client
   HTTP 202 ACCEPTED
   
5. Kafka → Ledger Service
   Consume: payments.transfer.command
   
6. Ledger Service → PostgreSQL
   BEGIN TRANSACTION
   INSERT journal_entries (DEBIT)
   INSERT journal_entries (CREDIT)
   COMMIT
   
7. PostgreSQL → Debezium
   WAL stream: journal_entries changes
   
8. Debezium → Kafka
   Publish: dbserver1.public.journal_entries
   
9. Kafka → Balance Projection
   Consume CDC event
   
10. Balance Projection → PostgreSQL
    UPDATE account_balances (ACC001: -100)
    UPDATE account_balances (ACC002: +100)
    
11. Ledger Service → Kafka
    Publish: ledger.posted
```

---

### Сценарий 2: Ошибка (недостаточно средств)

```
1-5. [Same as above]

6. Ledger Service → PostgreSQL
   BEGIN TRANSACTION
   Check balance
   Balance insufficient!
   ROLLBACK
   
7. Ledger Service → Kafka
   Publish: ledger.compensation.request
   
8. Kafka → Compensation Service
   Consume compensation request
   
9. Compensation Service → PostgreSQL
   UPDATE transactions SET status='COMPENSATED'
   
10. Compensation Service → Kafka
    Publish: ledger.compensated
```

---

## 📌 Следующий раздел

Теперь, когда вы понимаете архитектуру, давайте разберем **как работает перевод денег пошагово**:

➡️ **[Часть 3: Переводы Денег и SAGA →](./03_PAYMENT_FLOW_AND_SAGA.md)**

---

[← Назад к оглавлению](./COMPLETE_GUIDE_INDEX.md)

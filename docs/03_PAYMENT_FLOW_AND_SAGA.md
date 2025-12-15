# 💸 Часть 3: Бизнес-логика и SAGA Паттерн

## Содержание
- [Как Работает Перевод Денег](#как-работает-перевод-денег)
- [SAGA Паттерн](#saga-паттерн)
- [Идемпотентность](#идемпотентность)
- [Двойная Запись](#двойная-запись)
- [Компенсационные Транзакции](#компенсационные-транзакции)
- [Гарантии Консистентности](#гарантии-консистентности)
- [Примеры Реальных Сценариев](#примеры-реальных-сценариев)

---

## Как Работает Перевод Денег

### Общая Схема

```
┌──────────┐     ①      ┌──────────────┐     ②      ┌──────────────┐
│  Client  │───────────>│ Payments API │───────────>│    Kafka     │
└──────────┘   HTTP     └──────────────┘   Publish  └──────────────┘
                POST         202 ACCEPTED    Command         │
                                                              │ ③
                                                              ▼
┌──────────────┐     ④      ┌──────────────┐     ⑤      ┌──────────────┐
│  PostgreSQL  │<───────────│Ledger Service│<───────────│    Kafka     │
│   Database   │   Write    └──────────────┘   Consume  │   Consumer   │
└──────────────┘  Journal   Idempotency       Command   └──────────────┘
       │                    Double-Entry
       │ ⑥ CDC                                                   │
       ▼                                                         │ ⑦
┌──────────────┐                                                │
│   Debezium   │                                                │
└──────┬───────┘                                                │
       │ Publish CDC Event                                      │
       ▼                                                         │
┌──────────────┐     ⑧      ┌──────────────────┐               │
│    Kafka     │───────────>│Balance Projection│               │
│  CDC Topic   │            └──────────────────┘               │
└──────────────┘            Update Balances                    │
                                                                │
                            If Success:                         │
                            ✓ ledger.posted ───────────────────┘

                            If Error:
                            ✗ ledger.compensation.request
```

---

## Шаг за Шагом: Успешный Перевод

### Шаг 1: Клиент Отправляет Запрос

```bash
curl -X POST http://localhost:8081/api/v1/payments/transfer \
  -H "Content-Type: application/json" \
  -d '{
    "idempotency_key": "transfer-12345",
    "from_account": "ACC001",
    "to_account": "ACC002",
    "amount": 100.00,
    "currency": "USD",
    "description": "Payment for services"
  }'
```

**Что происходит в Payments API:**
1. Request попадает в `PaymentController`
2. **Rate Limiter** проверяет лимит (100 req/s)
3. **Валидация**:
   - `amount > 0`
   - `from_account != to_account`
   - `idempotency_key` не пустой
4. Генерируется `transactionId = UUID.randomUUID()`

**Код:**
```java
@PostMapping("/transfer")
public ResponseEntity<TransferResponse> transfer(@RequestBody TransferRequest request) {
    // 1. Валидация
    validateTransferRequest(request);

    // 2. Rate Limiter
    rateLimiter.acquirePermission(); // Блокирует если превышен лимит

    // 3. Генерация ID
    String transactionId = UUID.randomUUID().toString();

    // 4. Создание команды
    TransferCommand command = TransferCommand.builder()
        .transactionId(transactionId)
        .idempotencyKey(request.getIdempotencyKey())
        .fromAccount(request.getFromAccount())
        .toAccount(request.getToAccount())
        .amount(request.getAmount())
        .currency(request.getCurrency())
        .description(request.getDescription())
        .timestamp(Instant.now())
        .build();

    // 5. Публикация в Kafka (через Circuit Breaker)
    circuitBreaker.executeSupplier(() -> {
        kafkaTemplate.send("payments.transfer.command", transactionId, command);
        return null;
    });

    // 6. Возврат 202 ACCEPTED
    return ResponseEntity.accepted()
        .body(new TransferResponse(transactionId, "PENDING"));
}
```

**Ответ клиенту:**
```json
{
  "transaction_id": "a1b2c3d4-e5f6-4a5b-8c9d-0e1f2a3b4c5d",
  "status": "PENDING"
}
```

---

### Шаг 2: Kafka Доставляет Команду

Команда попадает в топик `payments.transfer.command`:

```json
{
  "transaction_id": "a1b2c3d4-e5f6-4a5b-8c9d-0e1f2a3b4c5d",
  "idempotency_key": "transfer-12345",
  "from_account": "ACC001",
  "to_account": "ACC002",
  "amount": 100.00,
  "currency": "USD",
  "description": "Payment for services",
  "timestamp": "2025-12-10T10:30:00Z"
}
```

**Гарантии Kafka:**
- `acks=all` - подтверждение от всех реплик
- `enable.idempotence=true` - дедупликация на уровне producer
- `isolation.level=read_committed` - читаем только закоммиченные сообщения

---

### Шаг 3: Ledger Service Получает Команду

**Код Kafka Listener:**
```java
@KafkaListener(
    topics = "payments.transfer.command",
    groupId = "ledger-service-group",
    containerFactory = "kafkaListenerContainerFactory"
)
public void processTransfer(TransferCommand command) {
    MDC.put("transaction_id", command.getTransactionId());
    logger.info("Received transfer command: {}", command);

    try {
        // 1. Проверка идемпотентности
        if (isAlreadyProcessed(command.getIdempotencyKey())) {
            logger.info("Duplicate request - idempotency hit");
            metrics.incrementIdempotencyHits();
            return; // Игнорируем дубликат
        }

        // 2. Запись в журнал (с retry)
        writeToJournal(command);

        // 3. Публикация события успеха
        publishSuccessEvent(command.getTransactionId());

        // 4. Manual commit offset
        acknowledgment.acknowledge();

    } catch (Exception e) {
        logger.error("Failed to process transfer", e);

        // 5. Публикация события компенсации
        publishCompensationRequest(command);

        // Не делаем acknowledge - сообщение будет redelivered
    } finally {
        MDC.clear();
    }
}
```

---

### Шаг 4: Проверка Идемпотентности

**Зачем нужна идемпотентность?**
- Защита от дубликатов при retry
- Одинаковый результат при повторных запросах
- Гарантия exactly-once обработки

**Таблица idempotency_store:**
```sql
CREATE TABLE idempotency_store (
    idempotency_key VARCHAR(255) PRIMARY KEY,
    request_hash VARCHAR(64) NOT NULL,
    transaction_id UUID NOT NULL,
    status VARCHAR(20) NOT NULL,  -- PENDING, COMPLETED, FAILED
    response_payload TEXT,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMP NOT NULL DEFAULT (NOW() + INTERVAL '24 hours')
);

CREATE INDEX idx_idempotency_expires ON idempotency_store(expires_at);
CREATE INDEX idx_idempotency_transaction ON idempotency_store(transaction_id);
```

**Код проверки:**
```java
private boolean isAlreadyProcessed(String idempotencyKey) {
    return idempotencyRepository
        .findByIdempotencyKey(idempotencyKey)
        .map(record -> {
            // Нашли запись
            if ("COMPLETED".equals(record.getStatus())) {
                // УЖЕ обработано успешно
                return true;
            } else if ("PENDING".equals(record.getStatus())) {
                // Обрабатывается прямо сейчас (другим worker)
                return true;
            } else {
                // FAILED - можно повторить
                return false;
            }
        })
        .orElse(false); // Записи нет - первая обработка
}
```

**Регистрация в idempotency store:**
```java
@Transactional
private void registerIdempotency(TransferCommand command) {
    String requestHash = calculateHash(command);

    IdempotencyRecord record = IdempotencyRecord.builder()
        .idempotencyKey(command.getIdempotencyKey())
        .requestHash(requestHash)
        .transactionId(command.getTransactionId())
        .status("PENDING")
        .createdAt(Instant.now())
        .expiresAt(Instant.now().plus(24, ChronoUnit.HOURS))
        .build();

    idempotencyRepository.save(record);
}

private String calculateHash(TransferCommand command) {
    String payload = String.join("|",
        command.getFromAccount(),
        command.getToAccount(),
        command.getAmount().toString(),
        command.getCurrency()
    );

    return DigestUtils.sha256Hex(payload);
}
```

---

### Шаг 5: Запись в Журнал (Double-Entry Bookkeeping)

**Принцип двойной записи:**
> Каждая транзакция создает ДВЕ записи:
> - **DEBIT** (дебет) - списание со счета отправителя
> - **CREDIT** (кредит) - зачисление на счет получателя
>
> **Правило:** DEBIT + CREDIT = 0

**Пример:**
```
Перевод 100 USD с ACC001 на ACC002:

Entry 1:
  account_id: ACC001
  entry_type: DEBIT
  amount: 100.00
  currency: USD

Entry 2:
  account_id: ACC002
  entry_type: CREDIT
  amount: 100.00
  currency: USD

Сумма: -100 + 100 = 0 ✓
```

**Код:**
```java
@Retryable(
    value = {SQLRecoverableException.class, OptimisticLockException.class},
    maxAttempts = 3,
    backoff = @Backoff(delay = 100, multiplier = 2)
)
@Transactional(isolation = Isolation.SERIALIZABLE)
public void writeToJournal(TransferCommand command) {
    try {
        // 1. Регистрируем в idempotency store
        registerIdempotency(command);

        // 2. Получаем gap-free offsets
        Long offset1 = sequenceGenerator.getNextOffset();
        Long offset2 = sequenceGenerator.getNextOffset();

        // 3. Создаем DEBIT запись
        JournalEntry debit = JournalEntry.builder()
            .offset(offset1)
            .transactionId(command.getTransactionId())
            .idempotencyKey(command.getIdempotencyKey())
            .accountId(command.getFromAccount())
            .entryType(EntryType.DEBIT)
            .amount(command.getAmount())
            .currency(command.getCurrency())
            .description(command.getDescription())
            .createdAt(Instant.now())
            .build();

        // 4. Создаем CREDIT запись
        JournalEntry credit = JournalEntry.builder()
            .offset(offset2)
            .transactionId(command.getTransactionId())
            .idempotencyKey(command.getIdempotencyKey())
            .accountId(command.getToAccount())
            .entryType(EntryType.CREDIT)
            .amount(command.getAmount())
            .currency(command.getCurrency())
            .description(command.getDescription())
            .createdAt(Instant.now())
            .build();

        // 5. Сохраняем обе записи
        journalRepository.save(debit);
        journalRepository.save(credit);

        // 6. Обновляем idempotency store
        idempotencyRepository.updateStatus(
            command.getIdempotencyKey(),
            "COMPLETED"
        );

        // 7. Commit транзакции
        // PostgreSQL SERIALIZABLE гарантирует консистентность

        logger.info("Journal entries created: transaction_id={}, offsets=[{}, {}]",
            command.getTransactionId(), offset1, offset2);

        // 8. Записываем метрики
        metrics.incrementJournalEntries();
        metrics.recordWriteLatency(stopwatch.elapsed(TimeUnit.MILLISECONDS));

    } catch (SerializationConflictException e) {
        // Конфликт SERIALIZABLE - retry сработает
        logger.warn("SERIALIZABLE conflict detected - retrying");
        metrics.incrementSerializationConflicts();
        throw e;
    }
}
```

**Gap-Free Offset Generator:**
```java
public class SequenceGenerator {

    @Transactional(isolation = Isolation.SERIALIZABLE)
    public Long getNextOffset() {
        // Используем PostgreSQL sequence
        Long offset = jdbcTemplate.queryForObject(
            "SELECT nextval('ledger_journal_offset_seq')",
            Long.class
        );
        return offset;
    }
}
```

**Таблица ledger_journal:**
```sql
CREATE TABLE ledger_journal (
    id BIGSERIAL PRIMARY KEY,
    offset BIGINT NOT NULL UNIQUE,
    transaction_id UUID NOT NULL,
    idempotency_key VARCHAR(255) NOT NULL,
    account_id VARCHAR(100) NOT NULL,
    entry_type VARCHAR(10) NOT NULL CHECK (entry_type IN ('DEBIT', 'CREDIT')),
    amount DECIMAL(19,2) NOT NULL,
    currency VARCHAR(3) NOT NULL,
    description TEXT,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),

    CONSTRAINT check_amount_positive CHECK (amount > 0)
);

-- Индексы для быстрого поиска
CREATE INDEX idx_journal_transaction ON ledger_journal(transaction_id);
CREATE INDEX idx_journal_account ON ledger_journal(account_id);
CREATE INDEX idx_journal_offset ON ledger_journal(offset);
CREATE INDEX idx_journal_idempotency ON ledger_journal(idempotency_key);
CREATE INDEX idx_journal_created ON ledger_journal(created_at DESC);
```

---

### Шаг 6: CDC (Change Data Capture)

**Debezium слушает WAL (Write-Ahead Log):**

```
PostgreSQL WAL:
┌────────────────────────────────────────────┐
│ INSERT INTO ledger_journal                 │
│   offset=123, transaction_id=..., DEBIT... │
├────────────────────────────────────────────┤
│ INSERT INTO ledger_journal                 │
│   offset=124, transaction_id=..., CREDIT...│
└────────────────────────────────────────────┘
         │
         │ Debezium reads WAL
         ▼
┌────────────────────────────────────────────┐
│ Kafka Topic: ledger.public.ledger_journal  │
├────────────────────────────────────────────┤
│ Event 1: { op: "c", after: {...DEBIT...} } │
│ Event 2: { op: "c", after: {...CREDIT...} }│
└────────────────────────────────────────────┘
```

**CDC Event Structure:**
```json
{
  "schema": {...},
  "payload": {
    "before": null,
    "after": {
      "id": 123,
      "offset": 123,
      "transaction_id": "a1b2c3d4-...",
      "idempotency_key": "transfer-12345",
      "account_id": "ACC001",
      "entry_type": "DEBIT",
      "amount": 100.00,
      "currency": "USD",
      "description": "Payment for services",
      "created_at": "2025-12-10T10:30:00Z"
    },
    "source": {
      "version": "1.9.0.Final",
      "connector": "postgresql",
      "name": "ledger",
      "ts_ms": 1733826600000,
      "snapshot": "false",
      "db": "ledger",
      "sequence": "[\"123456789\",\"123456790\"]",
      "schema": "public",
      "table": "ledger_journal",
      "txId": 12345,
      "lsn": 123456789
    },
    "op": "c",  // c=create, u=update, d=delete
    "ts_ms": 1733826600050
  }
}
```

---

### Шаг 7: Balance Projection Обновляет Балансы

**Kafka Listener в Balance Projection:**
```java
@KafkaListener(topics = "ledger.public.ledger_journal")
public void handleCDCEvent(String cdcEvent) {
    // 1. Парсинг CDC события
    CDCPayload payload = parseCDCEvent(cdcEvent);

    if (payload.getOp().equals("c")) {  // create
        JournalEntry entry = payload.getAfter();

        // 2. Вычисляем изменение баланса
        BigDecimal delta = calculateBalanceDelta(entry);

        // 3. Обновляем баланс с optimistic locking
        updateBalance(entry.getAccountId(), delta);
    }
}

private BigDecimal calculateBalanceDelta(JournalEntry entry) {
    if (entry.getEntryType() == EntryType.CREDIT) {
        return entry.getAmount(); // +100
    } else if (entry.getEntryType() == EntryType.DEBIT) {
        return entry.getAmount().negate(); // -100
    }
    throw new IllegalArgumentException("Unknown entry type");
}

@Transactional
@Retryable(
    value = OptimisticLockException.class,
    maxAttempts = 3
)
private void updateBalance(String accountId, BigDecimal delta) {
    AccountBalance balance = balanceRepository
        .findByAccountId(accountId)
        .orElseGet(() -> {
            // Первая транзакция для этого счета
            AccountBalance newBalance = new AccountBalance();
            newBalance.setAccountId(accountId);
            newBalance.setBalance(BigDecimal.ZERO);
            newBalance.setVersion(0L);
            return newBalance;
        });

    // Обновляем баланс
    balance.setBalance(balance.getBalance().add(delta));
    balance.setVersion(balance.getVersion() + 1);
    balance.setUpdatedAt(Instant.now());

    // Сохраняем (optimistic lock проверит version)
    balanceRepository.save(balance);

    logger.info("Balance updated: account={}, delta={}, new_balance={}",
        accountId, delta, balance.getBalance());
}
```

**Таблица account_balances:**
```sql
CREATE TABLE account_balances (
    id BIGSERIAL PRIMARY KEY,
    account_id VARCHAR(100) NOT NULL UNIQUE,
    balance DECIMAL(19,2) NOT NULL DEFAULT 0.00,
    version BIGINT NOT NULL DEFAULT 0,  -- Для optimistic locking
    updated_at TIMESTAMP NOT NULL DEFAULT NOW(),

    CONSTRAINT check_balance_non_negative CHECK (balance >= 0)
);

CREATE INDEX idx_balance_account ON account_balances(account_id);
```

**Optimistic Locking:**
```java
@Entity
@Table(name = "account_balances")
public class AccountBalance {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "account_id", unique = true, nullable = false)
    private String accountId;

    @Column(name = "balance", nullable = false)
    private BigDecimal balance;

    @Version  // JPA optimistic locking
    @Column(name = "version", nullable = false)
    private Long version;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;
}
```

---

## SAGA Паттерн

### Что Такое SAGA?

**SAGA** - это паттерн для управления распределенными транзакциями через последовательность локальных транзакций.

**Проблема:**
- Нельзя использовать обычные ACID транзакции между микросервисами
- Нужны распределенные транзакции

**Решение SAGA:**
- Разбить транзакцию на шаги
- Каждый шаг - локальная транзакция
- При ошибке - компенсирующие транзакции (откат)

### Типы SAGA

**1. Choreography-Based (используется в проекте):**
```
Service A ─┬─> Event 1 ──> Service B
           │
           └─> Event 2 ──> Service C

Если Service B failed:
  Service B ──> Compensation Event ──> Service A
```

**2. Orchestration-Based:**
```
           ┌──────────────┐
           │ Orchestrator │
           └──────┬───────┘
                  │
        ┌─────────┼─────────┐
        ▼         ▼         ▼
    Service A  Service B  Service C
```

### SAGA в Проекте

**Шаги SAGA для перевода:**

```
┌─────────────────────────────────────────────────────────┐
│              SAGA: Money Transfer                       │
├─────────────────────────────────────────────────────────┤
│                                                         │
│  Step 1: Payments API                                   │
│    ✓ Validate request                                  │
│    ✓ Publish transfer command                          │
│                                                         │
│  Step 2: Ledger Service                                 │
│    ✓ Check idempotency                                 │
│    ✓ Write to journal (DEBIT + CREDIT)                 │
│    ✓ Publish ledger.posted event                       │
│                                                         │
│  Step 3: Balance Projection                             │
│    ✓ Consume CDC event                                 │
│    ✓ Update account_balances                           │
│                                                         │
│  SAGA COMPLETED ✓                                       │
│                                                         │
└─────────────────────────────────────────────────────────┘
```

**Если произошла ошибка:**

```
┌─────────────────────────────────────────────────────────┐
│          SAGA: Money Transfer (Failed)                  │
├─────────────────────────────────────────────────────────┤
│                                                         │
│  Step 1: Payments API                                   │
│    ✓ Validate request                                  │
│    ✓ Publish transfer command                          │
│                                                         │
│  Step 2: Ledger Service                                 │
│    ✓ Check idempotency                                 │
│    ✗ FAILED: Insufficient funds                        │
│    ✓ Publish ledger.compensation.request               │
│                                                         │
│  Step 3: Compensation Service                           │
│    ✓ Consume compensation request                      │
│    ✓ Create reversal journal entries                   │
│    ✓ Publish ledger.compensated event                  │
│                                                         │
│  SAGA COMPENSATED ✓ (Rollback successful)              │
│                                                         │
└─────────────────────────────────────────────────────────┘
```

### Таблица saga_state

```sql
CREATE TABLE saga_state (
    id BIGSERIAL PRIMARY KEY,
    saga_id UUID NOT NULL UNIQUE,
    transaction_id UUID NOT NULL,
    saga_type VARCHAR(50) NOT NULL,  -- TRANSFER, REFUND, etc.
    status VARCHAR(20) NOT NULL,      -- STARTED, COMPLETED, COMPENSATED, FAILED
    current_step VARCHAR(50) NOT NULL,
    completed_steps TEXT[],           -- Array of completed steps
    requires_compensation BOOLEAN NOT NULL DEFAULT false,
    error_message TEXT,
    created_at TIMESTAMP NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMP NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_saga_transaction ON saga_state(transaction_id);
CREATE INDEX idx_saga_status ON saga_state(status);
```

### Компенсационные Транзакции

**Зачем нужна компенсация?**
- Откат изменений при ошибке
- Сохранение консистентности данных
- Аудит всех операций

**Типы ошибок:**
1. **Business errors** - insufficient funds, validation errors
2. **Technical errors** - database down, network issues
3. **Timeout** - long-running operation

**Код Compensation Handler:**
```java
@KafkaListener(topics = "ledger.compensation.request")
public void handleCompensationRequest(CompensationRequest request) {
    logger.warn("Compensation requested for transaction: {}",
        request.getTransactionId());

    try {
        // 1. Найти оригинальную транзакцию
        List<JournalEntry> originalEntries = journalRepository
            .findByTransactionId(request.getTransactionId());

        if (originalEntries.isEmpty()) {
            logger.error("No entries found for compensation");
            return;
        }

        // 2. Создать компенсирующие записи (реверс)
        List<JournalEntry> compensationEntries = createReversalEntries(
            originalEntries,
            request.getReason()
        );

        // 3. Сохранить в журнал
        journalRepository.saveAll(compensationEntries);

        // 4. Сохранить в compensation_log
        CompensationLog log = CompensationLog.builder()
            .originalTransactionId(request.getTransactionId())
            .compensationTransactionId(UUID.randomUUID())
            .reason(request.getReason())
            .compensatedAt(Instant.now())
            .build();

        compensationLogRepository.save(log);

        // 5. Обновить SAGA state
        sagaStateRepository.updateStatus(
            request.getTransactionId(),
            "COMPENSATED"
        );

        // 6. Публиковать событие успеха
        kafkaTemplate.send("ledger.compensated",
            new CompensatedEvent(request.getTransactionId()));

        logger.info("Compensation completed for transaction: {}",
            request.getTransactionId());

    } catch (Exception e) {
        logger.error("Compensation failed", e);
        // В production: отправить в DLQ (Dead Letter Queue)
    }
}

private List<JournalEntry> createReversalEntries(
        List<JournalEntry> originalEntries,
        String reason) {

    return originalEntries.stream()
        .map(original -> {
            // Реверсируем тип записи
            EntryType reversalType = original.getEntryType() == EntryType.DEBIT
                ? EntryType.CREDIT
                : EntryType.DEBIT;

            return JournalEntry.builder()
                .offset(sequenceGenerator.getNextOffset())
                .transactionId(UUID.randomUUID())  // Новый ID для компенсации
                .idempotencyKey("compensation-" + original.getIdempotencyKey())
                .accountId(original.getAccountId())
                .entryType(reversalType)  // DEBIT ⇄ CREDIT
                .amount(original.getAmount())
                .currency(original.getCurrency())
                .description("COMPENSATION: " + reason + " | Original: " + original.getDescription())
                .createdAt(Instant.now())
                .build();
        })
        .collect(Collectors.toList());
}
```

**Таблица compensation_log:**
```sql
CREATE TABLE compensation_log (
    id BIGSERIAL PRIMARY KEY,
    original_transaction_id UUID NOT NULL,
    compensation_transaction_id UUID NOT NULL,
    reason TEXT NOT NULL,
    compensated_at TIMESTAMP NOT NULL DEFAULT NOW(),

    FOREIGN KEY (original_transaction_id) REFERENCES ledger_journal(transaction_id)
);

CREATE INDEX idx_compensation_original ON compensation_log(original_transaction_id);
CREATE INDEX idx_compensation_compensated ON compensation_log(compensated_at DESC);
```

---

## Гарантии Консистентности

### 1. Exactly-Once Semantics

**Проблема:**
- Сообщения Kafka могут быть доставлены несколько раз
- Нужна exactly-once обработка

**Решение:**
```
Idempotency Store + Manual Offset Commit
```

**Код:**
```java
@KafkaListener(topics = "payments.transfer.command")
public void processTransfer(
        TransferCommand command,
        Acknowledgment acknowledgment) {

    try {
        // 1. Идемпотентная обработка
        processIdempotently(command);

        // 2. Только после успеха - commit offset
        acknowledgment.acknowledge();

    } catch (Exception e) {
        // НЕ делаем acknowledge
        // Kafka redelivery через некоторое время
        logger.error("Processing failed - will retry", e);
    }
}
```

### 2. SERIALIZABLE Isolation

**Что это:**
- Самый строгий уровень изоляции транзакций
- Предотвращает все аномалии (dirty reads, non-repeatable reads, phantom reads)
- Транзакции выглядят как последовательные

**Конфигурация:**
```yaml
spring:
  datasource:
    hikari:
      transaction-isolation: TRANSACTION_SERIALIZABLE
```

**Когда возникают конфликты:**
```sql
-- Transaction 1 (Thread 1)
BEGIN TRANSACTION ISOLATION LEVEL SERIALIZABLE;
SELECT * FROM ledger_journal WHERE account_id = 'ACC001';
-- Читает: balance = 1000

-- Transaction 2 (Thread 2) - ОДНОВРЕМЕННО
BEGIN TRANSACTION ISOLATION LEVEL SERIALIZABLE;
SELECT * FROM ledger_journal WHERE account_id = 'ACC001';
-- Читает: balance = 1000

-- Transaction 1 commits first
INSERT INTO ledger_journal (...);
COMMIT;  -- ✓ Success

-- Transaction 2 tries to commit
INSERT INTO ledger_journal (...);
COMMIT;  -- ✗ ERROR: could not serialize access due to concurrent update
```

**Retry Logic:**
```java
@Retryable(
    value = SerializationConflictException.class,
    maxAttempts = 3,
    backoff = @Backoff(delay = 100, multiplier = 2)
)
@Transactional(isolation = Isolation.SERIALIZABLE)
public void writeToJournal(TransferCommand command) {
    // При конфликте - автоматический retry
    // Попытка 1: delay 100ms
    // Попытка 2: delay 200ms
    // Попытка 3: delay 400ms
}
```

---

## Примеры Реальных Сценариев

### Сценарий 1: Успешный Перевод

```bash
# Клиент отправляет запрос
curl -X POST http://localhost:8081/api/v1/payments/transfer \
  -H "Content-Type: application/json" \
  -d '{
    "idempotency_key": "unique-key-123",
    "from_account": "ACC001",
    "to_account": "ACC002",
    "amount": 50.00,
    "currency": "USD",
    "description": "Test transfer"
  }'

# Ответ: 202 ACCEPTED
{
  "transaction_id": "tx-uuid-123",
  "status": "PENDING"
}

# Проверить баланс
curl http://localhost:8084/api/v1/balance/ACC001
# { "account_id": "ACC001", "balance": 950.00 }  # Было 1000

curl http://localhost:8084/api/v1/balance/ACC002
# { "account_id": "ACC002", "balance": 1050.00 }  # Было 1000
```

### Сценарий 2: Повторный Запрос (Idempotency)

```bash
# Первый запрос
curl -X POST http://localhost:8081/api/v1/payments/transfer \
  -d '{"idempotency_key": "key-456", "amount": 100, ...}'
# ✓ Success: transaction_id=tx-1

# Повторный запрос с ТЕМ ЖЕ idempotency_key
curl -X POST http://localhost:8081/api/v1/payments/transfer \
  -d '{"idempotency_key": "key-456", "amount": 100, ...}'
# ✓ Success: transaction_id=tx-1 (тот же!)
# Деньги списаны ОДИН раз

# Проверка в логах
# [INFO] Duplicate request detected: key-456
# [INFO] Idempotency hit - returning cached response
```

### Сценарий 3: Компенсация (Insufficient Funds)

```bash
# Попытка перевести больше, чем есть
curl -X POST http://localhost:8081/api/v1/payments/transfer \
  -d '{
    "from_account": "ACC001",
    "to_account": "ACC002",
    "amount": 10000.00,  # Баланс только 1000
    "currency": "USD"
  }'

# События:
# 1. Команда в Kafka
# 2. Ledger Service проверяет баланс
# 3. Недостаточно средств
# 4. Публикуется ledger.compensation.request
# 5. Компенсация создает reversal entries
# 6. SAGA state = COMPENSATED
```

---

## Ключевые Выводы

### Что Мы Узнали:

1. **Перевод денег** - это многошаговый процесс через события
2. **SAGA паттерн** - управление распределенными транзакциями
3. **Идемпотентность** - защита от дубликатов
4. **Double-Entry Bookkeeping** - DEBIT + CREDIT = 0
5. **CDC** - автоматическая синхронизация балансов
6. **Компенсация** - откат транзакций при ошибках
7. **SERIALIZABLE** - строгая консистентность журнала

### Паттерны и Принципы:

- ✅ **Event-Driven Architecture**
- ✅ **CQRS** (Command Query Responsibility Segregation)
- ✅ **Event Sourcing** (частичный)
- ✅ **Outbox Pattern** (через CDC)
- ✅ **Saga Choreography**
- ✅ **Idempotent Consumer**
- ✅ **Optimistic Locking**
- ✅ **Retry with Exponential Backoff**

---

## Следующие Шаги

**Для Углубленного Понимания:**
1. Изучите [Часть 4: Тестирование](./04_TESTING_GUIDE.md) - как протестировать SAGA
2. Изучите [Часть 5: Мониторинг](./05_MONITORING_AND_OPTIMIZATION.md) - метрики SAGA
3. Поэкспериментируйте с компенсацией
4. Реализуйте собственную SAGA для другого use case

**Практика:**
- Запустите ручные тесты из Части 4
- Проверьте метрики `saga_compensations_total`
- Изучите таблицы `saga_state` и `compensation_log`
- Симулируйте ошибки и проверьте компенсацию

---

**[← Предыдущая: Архитектура](./02_ARCHITECTURE_AND_COMPONENTS.md) | [Следующая: Тестирование →](./04_TESTING_GUIDE.md)**

**[↑ Вернуться к оглавлению](./COMPLETE_GUIDE_INDEX.md)**
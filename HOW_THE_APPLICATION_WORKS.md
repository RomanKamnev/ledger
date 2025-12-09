# Как Работает Платежная Платформа - Подробное Руководство для Новичков

## Содержание
1. [Введение](#введение)
2. [Что Это За Приложение](#что-это-за-приложение)
3. [Основные Компоненты](#основные-компоненты)
4. [Архитектура Системы](#архитектура-системы)
5. [Как Работает Перевод Денег](#как-работает-перевод-денег)
6. [Паттерн SAGA](#паттерн-saga)
7. [Гарантии Консистентности](#гарантии-консистентности)
8. [Механизмы Устойчивости](#механизмы-устойчивости)
9. [Мониторинг и Метрики](#мониторинг-и-метрики)
10. [Как Запустить Приложение](#как-запустить-приложение)

---

## Введение

Это учебное приложение демонстрирует, как построить **платежную платформу корпоративного уровня**, вдохновленную архитектурой таких компаний как Stripe, Revolut и Adyen. Несмотря на то, что это учебный проект, он использует реальные промышленные паттерны и практики.

### Для кого это руководство?
- Разработчики, начинающие работу с микросервисами
- Те, кто хочет понять распределенные транзакции
- Студенты, изучающие event-driven архитектуру
- Backend разработчики, интересующиеся финтех системами

### Что вы узнаете?
- Как работают распределенные транзакции через паттерн SAGA
- Что такое event-driven архитектура и зачем она нужна
- Как обеспечить exactly-once семантику обработки
- Как мониторить и профилировать Java приложения
- Как работает Change Data Capture (CDC)

---

## Что Это За Приложение

### Краткое Описание
Это **платежная платформа** для переводов денег между счетами с использованием:
- Immutable ledger журнала (неизменяемый журнал транзакций)
- Паттерна SAGA для распределенных транзакций
- Change Data Capture (CDC) для синхронизации балансов
- Строгих гарантий консистентности данных

### Ключевые Возможности

1. **Переводы Денег** - отправка денег с одного счета на другой
2. **Идемпотентность** - повторные запросы не создают дубликатов
3. **Аудит** - все операции записываются в неизменяемый журнал
4. **Консистентность** - балансы всегда корректны
5. **Компенсации** - откат транзакций при ошибках
6. **Мониторинг** - детальные метрики для отладки

---

## Основные Компоненты

Приложение состоит из **3 микросервисов** и **5 инфраструктурных компонентов**:

### Микросервисы

#### 1. Payments API (Порт 8081)
**Что делает:** Принимает запросы на перевод денег от клиентов

**Основные задачи:**
- Принимает HTTP POST запросы на `/api/v1/payments/transfer`
- Валидирует входящие данные (номера счетов, суммы)
- Генерирует уникальный ID транзакции (UUID)
- Публикует команду в Kafka топик `payments.transfer.command`
- Возвращает клиенту HTTP 202 ACCEPTED (принято в обработку)

**Защитные механизмы:**
- Rate Limiter - максимум 100 запросов в секунду
- Circuit Breaker - защита от проблем с Kafka
- Bulkhead - изоляция потоков для предотвращения каскадных отказов

**Простыми словами:** Это "входная дверь" системы. Когда вы хотите перевести деньги, вы обращаетесь сюда.

---

#### 2. Ledger Service (Порт 8082)
**Что делает:** Записывает все транзакции в журнал (ledger) и обеспечивает их корректность

**Основные задачи:**
- Слушает команды из Kafka топика `payments.transfer.command`
- Проверяет, не обрабатывали ли мы этот запрос раньше (идемпотентность)
- Создает записи в журнале используя **double-entry bookkeeping** (двойная запись)
  - DEBIT (дебет) - списание со счета отправителя
  - CREDIT (кредит) - зачисление на счет получателя
- Записывает все в PostgreSQL с уровнем изоляции SERIALIZABLE
- Публикует событие `ledger.posted` при успехе
- Публикует `ledger.compensation.request` при ошибках

**Механизм двойной записи:**
```
Перевод 100$ с ACC001 на ACC002:

Запись 1: ACC001 | DEBIT  | 100$ | "Перевод на ACC002"
Запись 2: ACC002 | CREDIT | 100$ | "Получение от ACC001"

Правило: DEBIT + CREDIT = 0 (сумма всех операций в транзакции равна нулю)
```

**Защитные механизмы:**
- SERIALIZABLE изоляция - предотвращает аномалии чтения
- Retry механизм - повторяет операции при конфликтах (макс. 3 попытки)
- Gap-free offsets - гарантирует отсутствие пропусков в журнале

**Простыми словами:** Это "бухгалтерия" системы. Здесь ведется строгий учет всех операций.

---

#### 3. Balance Projection (Порт 8084)
**Что делает:** Поддерживает актуальные балансы счетов для быстрого чтения

**Основные задачи:**
- Слушает CDC события от Debezium из топика `ledger.public.ledger_journal`
- Парсит изменения в журнале транзакций
- Вычисляет изменение баланса:
  - При CREDIT: баланс += сумма
  - При DEBIT: баланс -= сумма
- Обновляет таблицу `account_balances`
- Использует optimistic locking для предотвращения потери обновлений

**Модель консистентности:**
- **Eventual Consistency** (Итоговая консистентность)
- Баланс может отставать от журнала на несколько миллисекунд
- Но в итоге всегда сойдется с журналом

**Простыми словами:** Это "кэш балансов". Вместо того чтобы каждый раз считать баланс по всему журналу, мы держим готовую сумму.

---

### Инфраструктурные Компоненты

#### 1. PostgreSQL 16
**Назначение:** Основная база данных для хранения всех данных

**Таблицы:**

1. **ledger_journal** - Главная таблица с журналом транзакций
   - Хранит ВСЕ записи (DEBIT и CREDIT)
   - Неизменяемая (immutable) - записи НИКОГДА не удаляются и не меняются
   - Gap-free offsets - последовательные номера без пропусков
   - Индексы для быстрого поиска по счетам, транзакциям, типам

2. **idempotency_store** - Хранилище для защиты от дубликатов
   - Каждый запрос имеет уникальный `idempotency_key`
   - Если ключ уже есть - возвращаем сохраненный ответ
   - Вычисляется хеш запроса для дополнительной проверки

3. **account_balances** - Материализованное представление балансов
   - Быстрый доступ к текущему балансу
   - Обновляется через CDC от Debezium
   - Версионирование для optimistic locking

4. **saga_state** - Состояние распределенных транзакций
   - Отслеживает прогресс SAGA
   - Хранит завершенные шаги
   - Флаг необходимости компенсации

5. **compensation_log** - Лог компенсационных транзакций
   - Аудит всех откатов
   - Связь с оригинальными транзакциями

**Настройки:**
- `wal_level=logical` - включает логическую репликацию для CDC
- SERIALIZABLE изоляция - самый строгий уровень
- HikariCP connection pool - управление подключениями

---

#### 2. Apache Kafka
**Назначение:** Event bus для асинхронной коммуникации между сервисами

**Топики:**

1. **payments.transfer.command** - Команды на перевод
   - Producer: Payments API
   - Consumer: Ledger Service

2. **ledger.posted** - Успешные записи в журнал
   - Producer: Ledger Service
   - Consumers: Любые заинтересованные сервисы

3. **ledger.compensation.request** - Запросы на откат
   - Producer: Ledger Service
   - Consumer: Compensation Service

4. **ledger.public.ledger_journal** (CDC топик)
   - Producer: Debezium
   - Consumer: Balance Projection

**Настройки:**
- `acks=all` - ждем подтверждения от всех реплик
- `isolation.level=read_committed` - читаем только закоммиченные сообщения
- Manual offset commit - контролируем момент коммита

**Простыми словами:** Kafka это "почтовая служба" для сервисов. Один сервис отправляет письмо (событие), другие его получают и обрабатывают.

---

#### 3. Debezium Connect
**Назначение:** Change Data Capture (CDC) - отслеживание изменений в базе данных

**Как работает:**
1. Читает PostgreSQL Write-Ahead Log (WAL)
2. Преобразует изменения в события Kafka
3. Публикует в топик `ledger.public.ledger_journal`
4. Balance Projection читает эти события и обновляет балансы

**Преимущества CDC:**
- Не нужно менять код для отправки событий
- Гарантирует, что каждое изменение будет отправлено
- Низкая задержка (миллисекунды)
- Не перегружает основную базу

**Простыми словами:** Debezium это "шпион", который следит за изменениями в базе и сообщает об этом всем заинтересованным.

---

#### 4. Prometheus
**Назначение:** Сбор и хранение метрик со всех сервисов

**Что собирает:**
- JVM метрики (память, GC, потоки)
- Метрики приложения (latency, throughput, errors)
- Метрики инфраструктуры (CPU, память, диск)
- Бизнес метрики (количество транзакций, балансы)

**Алерты:**
- Высокий lag в Kafka
- Переполнение thread pool
- Высокое использование памяти
- Медленные запросы к БД
- Circuit breaker открыт

**Простыми словами:** Prometheus это "панель приборов" системы. Он собирает показатели со всех компонентов.

---

#### 5. Grafana
**Назначение:** Визуализация метрик и создание дашбордов

**Доступ:**
- URL: http://localhost:3000
- Login: admin / admin

**Дашборды:**
- JVM Metrics - память, GC, потоки
- Business Metrics - транзакции, балансы
- Infrastructure - CPU, memory, disk
- Backpressure - queue depth, consumer lag

**Простыми словами:** Grafana это "монитор", на котором мы видим графики и диаграммы работы системы.

---

## Архитектура Системы

### Общая Схема

```
┌─────────────┐
│   Client    │
└──────┬──────┘
       │ HTTP POST /transfer
       ▼
┌─────────────────────────────────────────┐
│        Payments API (8081)              │
│  ┌────────────────────────────────┐     │
│  │ Rate Limiter (100 req/s)       │     │
│  │ Circuit Breaker                │     │
│  │ Bulkhead (50 concurrent)       │     │
│  └────────────────────────────────┘     │
└──────┬──────────────────────────────────┘
       │ Kafka: payments.transfer.command
       ▼
┌─────────────────────────────────────────┐
│      Ledger Service (8082)              │
│  ┌────────────────────────────────┐     │
│  │ Idempotency Check              │     │
│  │ SERIALIZABLE Transaction       │     │
│  │ Double-Entry Bookkeeping       │     │
│  │ Retry Logic (3 attempts)       │     │
│  └────────────────────────────────┘     │
└──┬────────────┬─────────────────────────┘
   │            │
   │            │ Kafka: ledger.posted
   ▼            │
PostgreSQL      │
   │            │ Write-Ahead Log
   │            │
   ▼            ▼
Debezium ───────────> Kafka CDC Topic
                      │
                      ▼
              ┌───────────────────────────┐
              │ Balance Projection (8084) │
              │  Updates account_balances │
              └───────────────────────────┘
```

### Паттерны и Принципы

1. **Event-Driven Architecture**
   - Сервисы общаются через события, а не прямые вызовы
   - Слабая связанность (loose coupling)
   - Каждый сервис может развиваться независимо

2. **CQRS (Command Query Responsibility Segregation)**
   - Write Model: ledger_journal (строго консистентный)
   - Read Model: account_balances (итоговая консистентность)
   - Оптимизация под разные workloads

3. **Event Sourcing (частичный)**
   - Журнал как источник истины
   - Можно восстановить состояние системы из журнала
   - Полный аудит всех операций

4. **Saga Pattern**
   - Распределенные транзакции через события
   - Компенсирующие транзакции при ошибках

---

## Как Работает Перевод Денег

### Шаг за Шагом

#### 1. Клиент Отправляет Запрос

```bash
curl -X POST http://localhost:8081/api/v1/payments/transfer \
  -H "Content-Type: application/json" \
  -d '{
    "idempotency_key": "transfer-001",
    "from_account": "ACC001",
    "to_account": "ACC002",
    "amount": 100.00,
    "currency": "USD",
    "description": "Payment for services"
  }'
```

**Что происходит:**
- Request попадает в Payments API
- Rate Limiter проверяет лимит (100 req/s)
- Валидация полей (amount > 0, accounts не пустые)

---

#### 2. Payments API Публикует Команду

**Код в PaymentController:**
```java
@PostMapping("/transfer")
public ResponseEntity<TransferResponse> transfer(@RequestBody TransferRequest request) {
    // 1. Генерируем ID транзакции
    String transactionId = UUID.randomUUID().toString();

    // 2. Применяем rate limiter
    rateLimiter.acquirePermission();

    // 3. Публикуем в Kafka через Circuit Breaker
    circuitBreaker.executeSupplier(() -> {
        kafkaTemplate.send("payments.transfer.command",
                          transactionId,
                          request);
        return null;
    });

    // 4. Возвращаем 202 ACCEPTED
    return ResponseEntity.accepted()
        .body(new TransferResponse(transactionId, "PENDING"));
}
```

**В Kafka попадает:**
```json
{
  "transaction_id": "uuid-here",
  "idempotency_key": "transfer-001",
  "from_account": "ACC001",
  "to_account": "ACC002",
  "amount": 100.00,
  "currency": "USD",
  "description": "Payment for services",
  "timestamp": "2025-12-09T10:30:00Z"
}
```

---

#### 3. Ledger Service Обрабатывает Команду

**Шаг 3.1: Проверка Идемпотентности**

```java
@KafkaListener(topics = "payments.transfer.command")
public void processTransfer(TransferCommand command) {
    // 1. Проверяем, обрабатывали ли мы этот запрос
    Optional<IdempotencyRecord> existing =
        idempotencyStore.findByKey(command.getIdempotencyKey());

    if (existing.isPresent()) {
        // УЖЕ ОБРАБОТАН! Возвращаем кешированный ответ
        logger.info("Duplicate request detected: {}",
                   command.getIdempotencyKey());
        metrics.incrementIdempotencyHits();
        return; // Игнорируем дубликат
    }

    // 2. Вычисляем хеш запроса для дополнительной проверки
    String requestHash = calculateHash(command);

    // 3. Регистрируем в idempotency store
    idempotencyStore.register(
        command.getIdempotencyKey(),
        requestHash,
        "PENDING"
    );
}
```

**Шаг 3.2: Запись в Журнал (с Retry)**

```java
@Retryable(
    value = SQLRecoverableException.class,
    maxAttempts = 3,
    backoff = @Backoff(delay = 100)
)
@Transactional(isolation = Isolation.SERIALIZABLE)
public void writeToLedger(TransferCommand command) {
    try {
        // 1. Получаем следующий offset (gap-free)
        Long offset1 = getNextOffset();
        Long offset2 = getNextOffset();

        // 2. Создаем DEBIT запись (списание)
        JournalEntry debit = JournalEntry.builder()
            .offset(offset1)
            .transactionId(command.getTransactionId())
            .idempotencyKey(command.getIdempotencyKey())
            .accountId(command.getFromAccount())
            .entryType("DEBIT")
            .amount(command.getAmount())
            .currency(command.getCurrency())
            .description(command.getDescription())
            .createdAt(Instant.now())
            .build();

        // 3. Создаем CREDIT запись (зачисление)
        JournalEntry credit = JournalEntry.builder()
            .offset(offset2)
            .transactionId(command.getTransactionId())
            .idempotencyKey(command.getIdempotencyKey())
            .accountId(command.getToAccount())
            .entryType("CREDIT")
            .amount(command.getAmount())
            .currency(command.getCurrency())
            .description(command.getDescription())
            .createdAt(Instant.now())
            .build();

        // 4. Сохраняем обе записи
        journalRepository.save(debit);
        journalRepository.save(credit);

        // 5. Коммитим транзакцию
        // PostgreSQL SERIALIZABLE гарантирует консистентность

        // 6. Обновляем idempotency store
        idempotencyStore.complete(
            command.getIdempotencyKey(),
            "COMPLETED",
            buildResponse(command)
        );

        // 7. Публикуем событие успеха
        kafkaTemplate.send("ledger.posted",
            new LedgerPostedEvent(command.getTransactionId()));

        // 8. Записываем метрики
        metrics.incrementJournalEntries();
        metrics.recordWriteLatency(latency);

    } catch (SerializationConflictException e) {
        // Конфликт SERIALIZABLE - retry сработает автоматически
        metrics.incrementSerializationConflicts();
        throw e;
    }
}
```

**Что делает SERIALIZABLE:**
- Гарантирует, что параллельные транзакции выглядят как последовательные
- Предотвращает phantom reads, non-repeatable reads
- Может вызвать конфликты при высокой нагрузке
- Retry механизм повторяет операцию при конфликте

---

#### 4. Debezium Захватывает Изменения

**Что происходит в PostgreSQL:**
1. После COMMIT транзакции изменения попадают в WAL (Write-Ahead Log)
2. Debezium читает WAL через logical replication slot
3. Преобразует изменения в JSON события
4. Публикует в Kafka топик `ledger.public.ledger_journal`

**Событие в Kafka:**
```json
{
  "schema": {...},
  "payload": {
    "before": null,
    "after": {
      "offset": 12345,
      "transaction_id": "uuid-here",
      "account_id": "ACC001",
      "entry_type": "DEBIT",
      "amount": 100.00,
      "currency": "USD",
      "created_at": "2025-12-09T10:30:01Z"
    },
    "op": "c",  // Create operation
    "ts_ms": 1702120201000
  }
}
```

---

#### 5. Balance Projection Обновляет Балансы

```java
@KafkaListener(topics = "ledger.public.ledger_journal")
public void processJournalEntry(String cdcEvent) {
    // 1. Парсим CDC событие
    ChangeEvent event = parseDebeziumEvent(cdcEvent);
    JournalEntry entry = event.getAfter();

    // 2. Вычисляем изменение баланса
    BigDecimal delta = calculateDelta(entry);
    // DEBIT: delta = -amount
    // CREDIT: delta = +amount

    // 3. Обновляем баланс с optimistic locking
    @Transactional
    public void updateBalance(String accountId, BigDecimal delta, Long offset) {
        AccountBalance balance = balanceRepository
            .findByAccountId(accountId)
            .orElse(createNew(accountId));

        // Проверяем, не обрабатывали ли мы это событие
        if (offset <= balance.getLastOffset()) {
            logger.warn("Duplicate CDC event: {}", offset);
            return;
        }

        // Обновляем баланс
        balance.setBalance(balance.getBalance().add(delta));
        balance.setLastOffset(offset);
        balance.setVersion(balance.getVersion() + 1); // Optimistic lock
        balance.setUpdatedAt(Instant.now());

        balanceRepository.save(balance);

        metrics.incrementBalanceUpdates();
    }
}
```

**Optimistic Locking:**
```sql
UPDATE account_balances
SET balance = balance + ?,
    last_offset = ?,
    version = version + 1,
    updated_at = ?
WHERE account_id = ?
  AND version = ?  -- Проверка версии!
```

Если версия изменилась (кто-то другой обновил) - получим ошибку и повторим.

---

#### 6. Транзакция Завершена

**Состояние системы:**

**ledger_journal:**
```
offset | transaction_id | account_id | entry_type | amount | currency
-------|----------------|------------|------------|--------|----------
12345  | uuid-here      | ACC001     | DEBIT      | 100.00 | USD
12346  | uuid-here      | ACC002     | CREDIT     | 100.00 | USD
```

**account_balances:**
```
account_id | balance | last_offset | version
-----------|---------|-------------|--------
ACC001     | 900.00  | 12345       | 1
ACC002     | 100.00  | 12346       | 1
```

**idempotency_store:**
```
idempotency_key | request_hash | status    | response_json
----------------|--------------|-----------|---------------
transfer-001    | abc123...    | COMPLETED | {"status": "SUCCESS", ...}
```

---

### Что Если Клиент Отправит Повторный Запрос?

```bash
# Повторяем ТОЧНО ТОТ ЖЕ запрос
curl -X POST http://localhost:8081/api/v1/payments/transfer \
  -H "Content-Type: application/json" \
  -d '{
    "idempotency_key": "transfer-001",  # ТОТ ЖЕ ключ!
    ...
  }'
```

**Что происходит:**
1. Payments API публикует команду в Kafka (не знает о дубликатах)
2. Ledger Service получает команду
3. Проверяет idempotency_store - находит ключ!
4. Возвращает кешированный ответ
5. **НЕ создает новые записи в журнале**
6. Метрика `ledger_idempotency_hits_total` увеличивается

**Результат:** Деньги НЕ переведены дважды!

---

## Паттерн SAGA

### Что Такое SAGA?

SAGA это паттерн для управления распределенными транзакциями. Вместо одной большой ACID транзакции, мы делаем:
1. Серию локальных транзакций
2. Каждая публикует событие при успехе
3. При ошибке запускаем компенсирующие транзакции

### Типы SAGA

**Choreography (Хореография)** - используется в этом проекте:
- Сервисы общаются через события
- Нет центрального координатора
- Каждый сервис знает, что делать при получении события

**Orchestration (Оркестрация)** - альтернатива:
- Есть центральный Saga Orchestrator
- Он командует всеми сервисами
- Проще отслеживать состояние, но создает single point of failure

### Компенсационный Сценарий

**Ситуация:** При записи в журнал обнаружена ошибка (например, недостаточно средств)

#### Шаг 1: Валидация Падает

```java
public void validateTransfer(TransferCommand command) {
    // Проверяем баланс
    BigDecimal balance = getAccountBalance(command.getFromAccount());

    if (balance.compareTo(command.getAmount()) < 0) {
        // НЕДОСТАТОЧНО СРЕДСТВ!
        throw new InsufficientFundsException(
            "Account " + command.getFromAccount() +
            " has insufficient funds"
        );
    }
}
```

#### Шаг 2: Публикуется Запрос на Компенсацию

```java
catch (InsufficientFundsException e) {
    // Публикуем запрос на откат
    CompensationRequest request = CompensationRequest.builder()
        .sagaId(UUID.randomUUID().toString())
        .transactionId(command.getTransactionId())
        .idempotencyKey(command.getIdempotencyKey())
        .reason("INSUFFICIENT_FUNDS")
        .build();

    kafkaTemplate.send("ledger.compensation.request", request);

    // Обновляем saga_state
    sagaStateRepository.save(
        new SagaState(request.getSagaId(), "COMPENSATION_REQUIRED")
    );
}
```

#### Шаг 3: Compensation Service Откатывает

```java
@KafkaListener(topics = "ledger.compensation.request")
public void compensate(CompensationRequest request) {
    // Находим оригинальные записи
    List<JournalEntry> originalEntries =
        journalRepository.findByTransactionId(request.getTransactionId());

    // Создаем ОБРАТНЫЕ записи
    for (JournalEntry original : originalEntries) {
        JournalEntry reverse = JournalEntry.builder()
            .offset(getNextOffset())
            .transactionId(request.getSagaId()) // Новый ID для компенсации
            .accountId(original.getAccountId())
            .entryType(reverseType(original.getEntryType())) // DEBIT <-> CREDIT
            .amount(original.getAmount())
            .currency(original.getCurrency())
            .description("COMPENSATION: " + request.getReason())
            .metadata(json(compensationInfo))
            .build();

        journalRepository.save(reverse);
    }

    // Логируем компенсацию
    compensationLogRepository.save(
        new CompensationLog(
            request.getSagaId(),
            request.getTransactionId(),
            "COMPLETED",
            "Successfully compensated"
        )
    );

    // Публикуем событие завершения
    kafkaTemplate.send("ledger.compensation.completed",
        new CompensationCompleted(request.getSagaId()));
}

private String reverseType(String type) {
    return type.equals("DEBIT") ? "CREDIT" : "DEBIT";
}
```

**Результат в БД:**
```
offset | transaction_id | account_id | entry_type | amount | description
-------|----------------|------------|------------|--------|-------------
12345  | tx-001         | ACC001     | DEBIT      | 100.00 | Payment
12346  | tx-001         | ACC002     | CREDIT     | 100.00 | Payment
12347  | saga-002       | ACC001     | CREDIT     | 100.00 | COMPENSATION
12348  | saga-002       | ACC002     | DEBIT      | 100.00 | COMPENSATION
```

**Итоговый баланс:** ACC001 = 0, ACC002 = 0 (всё откатилось)

---

## Гарантии Консистентности

### 1. Strong Consistency (Строгая Консистентность)

**Где:** ledger_journal

**Как достигается:**
- SERIALIZABLE изоляция транзакций
- Gap-free offsets через PostgreSQL sequences
- Двойная запись (DEBIT + CREDIT = 0)

**Гарантии:**
- Журнал ВСЕГДА корректен
- Нет потерянных транзакций
- Нет дублирований (через idempotency)
- Балансы можно пересчитать из журнала

**Проверка консистентности:**
```sql
-- Каждая транзакция должна быть сбалансирована
SELECT transaction_id,
       SUM(CASE WHEN entry_type = 'DEBIT' THEN -amount
                WHEN entry_type = 'CREDIT' THEN amount
           END) as balance
FROM ledger_journal
GROUP BY transaction_id
HAVING SUM(...) != 0;  -- Должно вернуть 0 строк!
```

---

### 2. Eventual Consistency (Итоговая Консистентность)

**Где:** account_balances

**Как достигается:**
- CDC события от Debezium
- Offset tracking для идемпотентности
- Optimistic locking для параллельных обновлений

**Гарантии:**
- Баланс может отставать на миллисекунды
- Но в итоге ВСЕГДА сойдется с журналом
- Нет потерянных обновлений (optimistic lock)

**Проверка консистентности:**
```sql
-- Сравниваем балансы с журналом
WITH journal_balances AS (
    SELECT account_id,
           SUM(CASE WHEN entry_type = 'CREDIT' THEN amount
                    WHEN entry_type = 'DEBIT' THEN -amount
               END) as calculated_balance
    FROM ledger_journal
    GROUP BY account_id
)
SELECT j.account_id,
       j.calculated_balance,
       a.balance as projection_balance,
       j.calculated_balance - a.balance as diff
FROM journal_balances j
JOIN account_balances a ON j.account_id = a.account_id
WHERE j.calculated_balance != a.balance;
```

Если есть расхождения - значит CDC еще не обработал последние изменения.

---

### 3. Exactly-Once Semantics

**Проблема:** Сообщения в Kafka могут доставляться несколько раз (at-least-once)

**Решение - Идемпотентность:**

1. **На уровне API:**
   - Клиент передает `idempotency_key`
   - Ключ уникален для каждой бизнес-операции
   - Пример: `payment-user123-20251209-001`

2. **На уровне Ledger Service:**
   - Проверяем idempotency_store перед обработкой
   - Если ключ существует - возвращаем кешированный ответ
   - Если нет - обрабатываем и сохраняем результат

3. **На уровне Balance Projection:**
   - Отслеживаем last_offset для каждого аккаунта
   - Если offset <= last_offset - игнорируем (уже обработано)

**Результат:** Каждая операция выполняется РОВНО ОДИН РАЗ.

---

## Механизмы Устойчивости

### 1. Circuit Breaker (Автоматический Выключатель)

**Назначение:** Предотвращает каскадные сбои при проблемах с Kafka

**Конфигурация (payments-api/application.yml:73-77):**
```yaml
circuitbreaker:
  instances:
    kafka-producer:
      failure-rate-threshold: 50      # Открывается при 50% ошибок
      slow-call-duration-threshold: 2s # Медленный вызов = > 2 сек
      wait-duration-in-open-state: 30s # Закрывается через 30 сек
      sliding-window-size: 10          # Окно для подсчета ошибок
```

**Состояния:**
1. **CLOSED** (Закрыт) - Нормальная работа
2. **OPEN** (Открыт) - Слишком много ошибок, блокируем запросы
3. **HALF_OPEN** (Полуоткрыт) - Пробуем восстановиться

**Код:**
```java
@CircuitBreaker(name = "kafka-producer", fallbackMethod = "fallbackPublish")
public void publishCommand(TransferCommand command) {
    kafkaTemplate.send("payments.transfer.command", command);
}

public void fallbackPublish(TransferCommand command, Exception e) {
    // Возвращаем HTTP 503 Service Unavailable
    throw new ServiceUnavailableException(
        "Payment processing is temporarily unavailable"
    );
}
```

**Метрика:** `resilience4j_circuitbreaker_state{name="kafka-producer"}`

---

### 2. Rate Limiter (Ограничитель Скорости)

**Назначение:** Защита от DDoS и перегрузки

**Конфигурация (payments-api/application.yml:89-92):**
```yaml
ratelimiter:
  instances:
    payment-api:
      limit-for-period: 100        # 100 запросов
      limit-refresh-period: 1s     # за 1 секунду
      timeout-duration: 0s         # без ожидания
```

**Код:**
```java
@RateLimiter(name = "payment-api")
@PostMapping("/transfer")
public ResponseEntity<TransferResponse> transfer(@RequestBody TransferRequest request) {
    // Если лимит превышен - выбрасывается RequestNotPermitted
    return processTransfer(request);
}

@ExceptionHandler(RequestNotPermitted.class)
public ResponseEntity<ErrorResponse> handleRateLimit(RequestNotPermitted e) {
    return ResponseEntity.status(429) // HTTP 429 Too Many Requests
        .body(new ErrorResponse("Rate limit exceeded. Try again later."));
}
```

**Метрика:** `resilience4j_ratelimiter_available_permissions{name="payment-api"}`

---

### 3. Bulkhead (Изоляция Потоков)

**Назначение:** Изолировать операции, чтобы проблемы в одной не влияли на другие

**Конфигурация (payments-api/application.yml:101-103):**
```yaml
bulkhead:
  instances:
    payment-operations:
      max-concurrent-calls: 10   # Максимум 10 параллельных операций
      max-wait-duration: 0ms     # Не ждем, сразу отклоняем
```

**Аналогия:** Отсеки на корабле. Если один протекает - остальные в порядке.

---

### 4. Retry (Повторные Попытки)

**Назначение:** Автоматически повторять операции при временных сбоях

**Конфигурация (LedgerService.java):**
```java
@Retryable(
    value = {
        SQLRecoverableException.class,
        SerializationConflictException.class
    },
    maxAttempts = 3,
    backoff = @Backoff(delay = 100, multiplier = 2)
)
public void writeToLedger(TransferCommand command) {
    // Попытка 1: задержка 0ms
    // Попытка 2: задержка 100ms
    // Попытка 3: задержка 200ms
}
```

**Когда используется:**
- SERIALIZABLE конфликты в PostgreSQL
- Временные проблемы с сетью
- Deadlocks

**Метрика:** `ledger_retries_total`

---

### 5. Backpressure (Обратное Давление)

**Проблема:** Kafka отправляет сообщения быстрее, чем мы можем обработать

**Решение - Thread Pool с Очередью:**

**Конфигурация (LedgerService.java):**
```java
@Bean
public ThreadPoolTaskExecutor kafkaConsumerExecutor() {
    ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
    executor.setCorePoolSize(10);           // 10 рабочих потоков
    executor.setMaxPoolSize(10);            // Не расширяется
    executor.setQueueCapacity(50);          // Очередь на 50 задач
    executor.setRejectedExecutionHandler(
        new ThreadPoolExecutor.CallerRunsPolicy() // Замедляем Kafka!
    );
    return executor;
}
```

**Как работает:**
1. Приходит сообщение из Kafka
2. Если есть свободный поток - обрабатываем сразу
3. Если все заняты - кладем в очередь (макс. 50)
4. Если очередь полна - выполняем в потоке Kafka Consumer
5. Это ЗАМЕДЛЯЕТ чтение из Kafka = backpressure!

**Метрики:**
- `executor_queued_tasks{name="kafka.consumer.executor"}` - размер очереди
- `executor_active_threads` - активные потоки
- `kafka_consumer_fetch_manager_records_lag_max` - lag в Kafka

**Алерт (prometheus-alerts.yml:37-45):**
```yaml
- alert: ThreadPoolQueueFull
  expr: executor_queued_tasks >= 50
  annotations:
    description: "CallerRunsPolicy активен - замедляем Kafka"
```

---

## Мониторинг и Метрики

### Prometheus Metrics

Все сервисы экспортируют метрики на `/actuator/prometheus`

#### JVM Метрики

1. **Память:**
   - `jvm_memory_used_bytes` - использованная память
   - `jvm_memory_max_bytes` - максимальная память
   - `jvm_memory_committed_bytes` - зарезервированная память

2. **Garbage Collection:**
   - `jvm_gc_pause_seconds` - длительность GC пауз
   - `jvm_gc_memory_allocated_bytes` - выделенная память
   - `jvm_gc_memory_promoted_bytes` - promoted в old generation

3. **Потоки:**
   - `jvm_threads_live_threads` - живые потоки
   - `jvm_threads_daemon_threads` - daemon потоки
   - `jvm_threads_peak_threads` - пиковое количество

#### Бизнес Метрики

**Ledger Service:**
```java
// Счетчики
meterRegistry.counter("ledger.journal.entries.total").increment();
meterRegistry.counter("ledger.idempotency.hits.total").increment();
meterRegistry.counter("ledger.retries.total", "reason", "serialization_conflict").increment();

// Гистограммы (для latency)
Timer.builder("ledger.journal.write.time")
    .publishPercentileHistogram()
    .register(meterRegistry)
    .record(() -> writeToLedger(command));

// Gauge (текущее значение)
meterRegistry.gauge("ledger.current.offset", journalRepository.getMaxOffset());
```

**Доступные метрики:**
- `ledger_journal_entries_total` - всего записей в журнале
- `ledger_idempotency_hits_total` - повторные запросы
- `ledger_retries_total` - количество retry
- `ledger_serialization_conflicts` - SERIALIZABLE конфликты
- `ledger_journal_write_time` - latency записи (p50, p95, p99)

**Balance Projection:**
- `balance_updates_total` - обновления балансов
- `balance_cdc_lag_seconds` - задержка CDC

**SAGA:**
- `saga_compensations_total` - компенсационные транзакции
- `saga_state_transitions` - переходы состояний SAGA

#### Инфраструктурные Метрики

**Kafka:**
- `kafka_consumer_fetch_manager_records_lag_max` - consumer lag
- `kafka_consumer_fetch_manager_fetch_latency_avg` - latency чтения
- `kafka_producer_request_latency_avg` - latency отправки

**PostgreSQL (HikariCP):**
- `hikaricp_connections_active` - активные подключения
- `hikaricp_connections_idle` - простаивающие
- `hikaricp_connections_pending` - ожидающие
- `hikaricp_connections_utilization` - процент использования

**Thread Pool:**
- `executor_active_threads` - активные потоки
- `executor_queued_tasks` - задачи в очереди
- `executor_completed_tasks_total` - завершенные задачи

**Resilience4j:**
- `resilience4j_circuitbreaker_state` - состояние circuit breaker
- `resilience4j_ratelimiter_available_permissions` - доступные разрешения
- `resilience4j_bulkhead_available_concurrent_calls` - свободные слоты

---

### Grafana Dashboards

**Доступ:** http://localhost:3000 (admin / admin)

#### 1. JVM Dashboard

**Что показывает:**
- Heap Memory Usage - график использования heap
- GC Pause Times - длительность GC пауз
- Thread Count - количество потоков
- CPU Usage - загрузка процессора

**Импорт готового:**
```
Dashboard ID: 4701 (JVM Micrometer)
```

#### 2. Business Metrics Dashboard

**Панели:**
- Transactions Per Second - пропускная способность
- Journal Write Latency (p50, p95, p99) - распределение latency
- Idempotency Hits - повторные запросы
- Serialization Conflicts - конфликты SERIALIZABLE

**Queries:**
```promql
# Transactions per second
rate(ledger_journal_entries_total[5m]) / 2  # Делим на 2 (DEBIT + CREDIT)

# P99 latency
histogram_quantile(0.99,
  rate(ledger_journal_write_time_bucket[5m]))

# Conflict rate per minute
rate(ledger_serialization_conflicts[5m]) * 60
```

#### 3. Backpressure Dashboard

**Панели:**
- Thread Pool Queue Depth - заполненность очереди
- Kafka Consumer Lag - отставание от Kafka
- Database Connection Pool - использование подключений
- Processing Rate - скорость обработки

**Алерты:**
- Queue > 40 - WARNING (скоро backpressure)
- Queue = 50 - CRITICAL (backpressure активен)
- Consumer Lag > 1000 - CRITICAL

---

### Практические Сценарии Мониторинга

#### Сценарий 1: Медленные Запросы к БД

**Симптомы:**
- `ledger_journal_write_time` p99 > 2s
- `hikaricp_connections_utilization` > 90%
- `executor_queued_tasks` растет

**Диагностика:**
```bash
# 1. Проверить активные запросы в PostgreSQL
docker exec ledger-postgres psql -U ledger_user -d ledger_db -c \
  "SELECT pid, now() - query_start as duration, query
   FROM pg_stat_activity
   WHERE state = 'active'
   ORDER BY duration DESC;"

# 2. Проверить locks
docker exec ledger-postgres psql -U ledger_user -d ledger_db -c \
  "SELECT * FROM pg_locks WHERE NOT granted;"

# 3. Проверить индексы
docker exec ledger-postgres psql -U ledger_user -d ledger_db -c \
  "SELECT schemaname, tablename, indexname
   FROM pg_indexes
   WHERE tablename = 'ledger_journal';"
```

**Решения:**
- Добавить недостающие индексы
- Увеличить connection pool (HikariCP)
- Оптимизировать запросы
- Рассмотреть partitioning для больших таблиц

---

#### Сценарий 2: Высокий Consumer Lag

**Симптомы:**
- `kafka_consumer_fetch_manager_records_lag_max` > 1000
- `executor_queued_tasks` = 50 (full)
- `balance_cdc_lag_seconds` растет

**Диагностика:**
```bash
# 1. Проверить топики в Kafka UI
# Открыть http://localhost:8080

# 2. Проверить consumer groups
docker exec ledger-kafka kafka-consumer-groups \
  --bootstrap-server localhost:9092 \
  --describe --group ledger-service-group

# 3. Проверить throughput
# В Grafana: rate(kafka_consumer_records_consumed_total[1m])
```

**Решения:**
- Увеличить количество партиций в Kafka
- Увеличить thread pool size (осторожно с SERIALIZABLE!)
- Добавить больше consumer instances
- Оптимизировать обработку сообщений

---

#### Сценарий 3: Memory Leak

**Симптомы:**
- `jvm_memory_used_bytes{area="heap"}` постоянно растет
- Частые Full GC паузы
- `jvm_gc_pause_seconds` > 1s

**Диагностика:**
```bash
# 1. Сделать heap dump
docker exec ledger-service jcmd 1 GC.heap_dump /tmp/heapdump.hprof

# 2. Скопировать локально
docker cp ledger-service:/tmp/heapdump.hprof ./

# 3. Проанализировать в Eclipse MAT или VisualVM
```

**Решения:**
- Найти и исправить leak
- Увеличить heap size (-Xmx)
- Настроить GC (G1GC, ZGC)
- Добавить мониторинг allocation rate

---

## Как Запустить Приложение

### Системные Требования

**Минимальные:**
- CPU: 4 cores
- RAM: 8 GB
- Disk: 10 GB свободного места
- Docker 20.10+
- Docker Compose 2.0+
- Java 17+ (для локальной разработки)
- Maven 3.9+ (для сборки)

**Рекомендуемые:**
- CPU: 8 cores
- RAM: 16 GB
- SSD диск

---

### Быстрый Старт

#### 1. Запуск с Docker Compose

```bash
# Клонировать репозиторий (если еще не сделано)
cd /home/roman/MyDrive/ColabProjects/adversarial/ledger

# Запустить всю инфраструктуру и сервисы
docker-compose up -d

# Проверить статус
docker-compose ps

# Дождаться готовности (займет 1-2 минуты)
# Проверить health checks:
docker-compose ps | grep healthy
```

#### 2. Зарегистрировать Debezium Connector

```bash
# Подождать 30 секунд после запуска
sleep 30

# Зарегистрировать connector
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @debezium/ledger-connector.json

# Проверить статус
curl http://localhost:8083/connectors/ledger-connector/status | jq
```

#### 3. Проверить Работоспособность

```bash
# Payments API
curl http://localhost:8081/actuator/health

# Ledger Service
curl http://localhost:8082/actuator/health

# Balance Projection
curl http://localhost:8084/actuator/health
```

---

### Тестовый Перевод

```bash
# Отправить перевод на 100 USD
curl -X POST http://localhost:8081/api/v1/payments/transfer \
  -H "Content-Type: application/json" \
  -d '{
    "idempotency_key": "test-transfer-001",
    "from_account": "ACC001",
    "to_account": "ACC002",
    "amount": 100.00,
    "currency": "USD",
    "description": "Test transfer"
  }'

# Ожидаемый ответ:
# HTTP 202 ACCEPTED
# {
#   "transaction_id": "uuid-here",
#   "status": "PENDING"
# }
```

---

### Проверка Результатов

#### В PostgreSQL

```bash
# Подключиться к БД
docker exec -it ledger-postgres psql -U ledger_user -d ledger_db

# Проверить журнал
SELECT * FROM ledger_journal
WHERE idempotency_key = 'test-transfer-001';

# Проверить балансы
SELECT * FROM account_balances
WHERE account_id IN ('ACC001', 'ACC002');

# Выйти
\q
```

#### В Kafka UI

```
1. Открыть http://localhost:8080
2. Выбрать топик: payments.transfer.command
3. Увидеть отправленное сообщение
4. Выбрать топик: ledger.posted
5. Увидеть событие успешной записи
```

#### В Prometheus

```
1. Открыть http://localhost:9090
2. Query: ledger_journal_entries_total
3. Должно показать 2 (DEBIT + CREDIT)
4. Query: rate(ledger_journal_entries_total[5m])
5. Показывает throughput
```

#### В Grafana

```
1. Открыть http://localhost:3000
2. Login: admin / admin
3. Создать новый dashboard
4. Добавить панель с query:
   rate(ledger_journal_entries_total[5m]) / 2
5. Увидеть график транзакций в секунду
```

---

### Остановка и Очистка

```bash
# Остановить сервисы
docker-compose down

# Удалить volumes (ВНИМАНИЕ: удалит все данные!)
docker-compose down -v

# Удалить образы
docker-compose down --rmi all
```

---

## Следующие Шаги для Изучения

### 1. Эксперименты

**Тест идемпотентности:**
```bash
# Отправить ДВАЖДЫ с одним idempotency_key
# Проверить, что создана только 1 транзакция
```

**Тест компенсации:**
```bash
# Создать счет с нулевым балансом
# Попытаться перевести деньги (должно откатиться)
# Проверить compensation_log
```

**Нагрузочное тестирование:**
```bash
# Использовать Apache JMeter или k6
# Отправить 10000 запросов
# Проверить метрики в Grafana
```

---

### 2. Изучить Код

**Рекомендуемый порядок:**

1. **PaymentController** - входная точка
2. **IdempotencyService** - как работает идемпотентность
3. **LedgerService** - основная бизнес-логика
4. **CompensationService** - откаты транзакций
5. **BalanceProjectionService** - CDC processing

---

### 3. Модификации

**Идеи для улучшений:**

1. **Добавить API для чтения балансов**
   - GET /api/v1/accounts/{accountId}/balance

2. **Добавить webhook notifications**
   - Уведомлять клиентов о завершении транзакций

3. **Добавить multi-currency support**
   - Конвертация валют через внешний API

4. **Добавить fraud detection**
   - Проверка подозрительных транзакций

5. **Добавить Saga Orchestrator**
   - Сравнить choreography vs orchestration

---

### 4. Дополнительное Чтение

**Книги:**
- "Designing Data-Intensive Applications" - Martin Kleppmann
- "Microservices Patterns" - Chris Richardson
- "Building Event-Driven Microservices" - Adam Bellemare

**Статьи:**
- Stripe Engineering Blog: Payment Systems
- Uber Engineering: Reliable Reprocessing
- Google: Percolator Transaction Protocol

**Документация:**
- Debezium CDC: https://debezium.io/documentation
- PostgreSQL SERIALIZABLE: https://www.postgresql.org/docs/current/transaction-iso.html
- Apache Kafka: https://kafka.apache.org/documentation/

---

## Глоссарий

**ACID** - Atomicity, Consistency, Isolation, Durability - свойства транзакций

**CDC** (Change Data Capture) - отслеживание изменений в базе данных

**Circuit Breaker** - паттерн для защиты от каскадных сбоев

**CQRS** - Command Query Responsibility Segregation - разделение read/write моделей

**Debezium** - CDC платформа для захвата изменений из БД

**Double-Entry Bookkeeping** - двойная запись в бухгалтерии (DEBIT + CREDIT)

**Event Sourcing** - хранение всех изменений как событий

**Eventual Consistency** - итоговая консистентность (данные сойдутся позже)

**Idempotency** - свойство операции выполняться один раз при повторных вызовах

**Immutable** - неизменяемый (записи нельзя изменить или удалить)

**Journal/Ledger** - журнал транзакций

**Kafka** - распределенная платформа для streaming событий

**Optimistic Locking** - проверка версии при обновлении

**Saga** - паттерн для распределенных транзакций

**SERIALIZABLE** - самый строгий уровень изоляции транзакций

**Strong Consistency** - строгая консистентность (данные всегда актуальны)

**WAL** (Write-Ahead Log) - журнал упреждающей записи в PostgreSQL

---

## Получение Помощи

**Проблемы с запуском:**
```bash
# Проверить логи
docker-compose logs -f [service-name]

# Примеры:
docker-compose logs -f payments-api
docker-compose logs -f ledger-service
docker-compose logs -f postgres
```

**Очистить и перезапустить:**
```bash
docker-compose down -v
docker-compose up -d --build
```

**Проверить порты:**
```bash
# Убедиться, что порты не заняты
netstat -tulpn | grep -E '5432|9092|8081|8082|8084|3000|9090'
```

---

## Заключение

Это приложение демонстрирует реальные практики построения надежных финансовых систем:

**Вы изучили:**
- Event-driven архитектуру
- Паттерн SAGA для распределенных транзакций
- Exactly-once семантику обработки
- CDC для синхронизации данных
- Мониторинг и observability
- Resilience patterns (Circuit Breaker, Retry, Bulkhead)

**Ключевые выводы:**
1. Строгая консистентность для критичных данных (ledger)
2. Eventual consistency для read-оптимизированных view (balances)
3. Идемпотентность для exactly-once гарантий
4. Мониторинг для observability в production

Продолжайте экспериментировать и изучать код!

---

*Документ создан: 2025-12-09*
*Версия: 1.0*
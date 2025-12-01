# 🎓 Как Это Работает - Полное Объяснение для Новичков

## 📚 Оглавление
1. [Общая Картина](#общая-картина)
2. [Шаг за Шагом: Жизнь Одного Платежа](#шаг-за-шагом-жизнь-одного-платежа)
3. [Глубокое Погружение в Каждый Компонент](#глубокое-погружение-в-каждый-компонент)
4. [Почему Это Так Сложно?](#почему-это-так-сложно)
5. [Часто Задаваемые Вопросы](#часто-задаваемые-вопросы)

---

## Общая Картина

Представьте, что вы хотите перевести 100 долларов со своего счета на счет друга. В обычном банковском приложении это выглядит просто:

```
Ваш счет: $1000 → $900 (минус $100)
Счет друга: $500 → $600 (плюс $100)
```

Но что происходит внутри системы? Как гарантировать, что:
- Деньги не потеряются?
- Не создастся дубликат перевода, если вы нажали кнопку дважды?
- Система не упадет при 1000 одновременных переводов?
- Можно будет откатить перевод, если что-то пошло не так?

**Наша система решает все эти проблемы через 4 ключевых принципа:**

1. **Immutable Ledger** - Неизменяемый журнал (как блокчейн)
2. **Event-Driven** - События вместо прямых вызовов
3. **ACID Guarantees** - Строгая консистентность
4. **SAGA Pattern** - Распределенные транзакции

---

## Шаг за Шагом: Жизнь Одного Платежа

### 🎬 Сценарий
Алиса хочет перевести $100 Бобу.

### Шаг 0: Пользователь Нажимает Кнопку

```javascript
// Frontend отправляет HTTP запрос
fetch('http://api.bank.com/transfer', {
  method: 'POST',
  body: JSON.stringify({
    idempotency_key: 'payment_12345',  // Уникальный ключ (важно!)
    from_account: 'alice_account',
    to_account: 'bob_account',
    amount: 100.00,
    currency: 'USD'
  })
})
```

**Важно!** `idempotency_key` - это как штрих-код на посылке. Если вы отправили посылку дважды с одним штрих-кодом, почта доставит её только один раз.

---

### Шаг 1: Payments API Принимает Запрос

**Файл**: `payments-api/src/main/java/com/ledger/payments/controller/PaymentController.java`

```java
@PostMapping("/transfer")
public CompletableFuture<ResponseEntity<TransferResponse>> transfer(
    @Valid @RequestBody TransferRequest request) {
    
    // 1. Spring проверяет, что все поля заполнены правильно
    //    Например: amount > 0, currency = 3 буквы, и т.д.
    
    // 2. Передаем в сервис
    return paymentCommandService.sendTransferCommand(request);
}
```

**Что происходит:**
- `@Valid` - Spring автоматически проверяет все аннотации (`@NotNull`, `@Min`, и т.д.)
- Если что-то не так - сразу возвращается ошибка 400 Bad Request
- Если всё ОК - идём дальше в сервис

---

### Шаг 2: PaymentCommandService Создает Команду

**Файл**: `payments-api/src/main/java/com/ledger/payments/service/PaymentCommandService.java`

```java
public CompletableFuture<TransferResponse> sendTransferCommand(TransferRequest request) {
    
    // ✅ ШАГ 2.1: Генерируем уникальные ID
    String commandId = UUID.randomUUID().toString();      // Уникальный ID команды
    String transactionId = UUID.randomUUID().toString();  // Уникальный ID транзакции
    
    // ✅ ШАГ 2.2: Считаем хеш запроса (для проверки идемпотентности)
    String requestHash = calculateRequestHash(request);
    // Хеш нужен, чтобы убедиться, что при повторе запроса
    // мы получили ТОЧНО ТОТ ЖЕ запрос, а не другой с тем же ключом
    
    // ✅ ШАГ 2.3: Создаем команду для Kafka
    TransferCommand command = TransferCommand.builder()
        .commandId(commandId)
        .idempotencyKey(request.getIdempotencyKey())
        .transactionId(transactionId)
        .fromAccount(request.getFromAccount())
        .toAccount(request.getToAccount())
        .amount(request.getAmount())
        .currency(request.getCurrency())
        .requestedAt(Instant.now())
        .requestHash(requestHash)
        .build();
    
    // ✅ ШАГ 2.4: Отправляем в Kafka
    kafkaTemplate.send("payments.transfer.command", 
                       request.getIdempotencyKey(),  // Ключ для партиционирования
                       command);
    
    // ✅ ШАГ 2.5: Сразу возвращаем ответ клиенту (асинхронно!)
    return CompletableFuture.completedFuture(
        TransferResponse.builder()
            .transactionId(transactionId)
            .status("ACCEPTED")
            .message("Transfer command accepted")
            .build()
    );
}
```

**🤔 Почему так сложно?**

**Q: Зачем нужен `commandId` И `transactionId`?**
- `commandId` - ID команды (одна попытка выполнить платеж)
- `transactionId` - ID самого платежа (может быть несколько команд для одного платежа)

**Q: Зачем хеш?**
```java
// Пример 1: Один и тот же запрос (OK)
idempotency_key: "pay_001"
amount: 100
hash: "abc123"  // ✅ Вернем кешированный результат

// Пример 2: Другой запрос с тем же ключом (ERROR!)
idempotency_key: "pay_001"  // Тот же ключ
amount: 200  // Но другая сумма!
hash: "xyz789"  // ❌ Конфликт! Вернем ошибку
```

**Q: Почему возвращаем ответ сразу, не дожидаясь результата?**

Это паттерн **асинхронной обработки**:
```
Традиционный подход (синхронный):
Клиент → API → БД → API → Клиент
         [ждём 5 секунд]
         
Наш подход (асинхронный):
Клиент → API → Клиент ("Принято")
              ↓
            Kafka → Обработка в фоне
```

**Преимущества:**
- Клиент не ждёт
- API не падает при большой нагрузке
- Можно обрабатывать миллионы запросов

---

### Шаг 3: Kafka Доставляет Команду

**Что такое Kafka?**

Представьте очередь в почте:

```
[Отправитель] → [Почтовый ящик] → [Получатель]
   Payments API      Kafka Topic      Ledger Service
```

Kafka - это "супер-надежный почтовый ящик":
- Сообщения не теряются (хранятся на диске)
- Можно читать по несколько раз
- Миллионы сообщений в секунду

**Наш топик**: `payments.transfer.command`

```
Topic: payments.transfer.command
├─ Partition 0: [msg1, msg2, msg3]
├─ Partition 1: [msg4, msg5]
└─ Partition 2: [msg6, msg7, msg8]
```

**Важно!** Мы используем `idempotency_key` как ключ партиционирования. Это значит, что все сообщения с одним ключом попадут в одну партицию и будут обработаны **по порядку**.

---

### Шаг 4: Ledger Service Получает Команду

**Файл**: `ledger-service/src/main/java/com/ledger/journal/consumer/TransferCommandConsumer.java`

```java
@KafkaListener(topics = "payments.transfer.command")
public void consume(String message, Acknowledgment acknowledgment) {
    
    // ✅ ШАГ 4.1: Парсим JSON в объект
    TransferCommand command = objectMapper.readValue(message, TransferCommand.class);
    
    // ✅ ШАГ 4.2: Передаем в сервис для обработки
    journalWriterService.processTransferCommand(command);
    
    // ✅ ШАГ 4.3: Подтверждаем получение (manual acknowledgment)
    acknowledgment.acknowledge();
    // Это говорит Kafka: "Я обработал сообщение, можешь удалить его из очереди"
}
```

**🤔 Что если сервис упал во время обработки?**

```java
try {
    journalWriterService.processTransferCommand(command);
    acknowledgment.acknowledge();  // ✅ Успешно
} catch (Exception e) {
    // НЕ вызываем acknowledge()
    // Kafka автоматически вернет сообщение в очередь
    throw e;  // Retry!
}
```

---

### Шаг 5: Проверка Идемпотентности

**Файл**: `ledger-service/src/main/java/com/ledger/journal/service/IdempotencyService.java`

**Задача**: Проверить, не обрабатывали ли мы уже этот запрос?

```java
public Optional<String> checkIdempotency(String idempotencyKey, String requestHash) {
    
    // ✅ ШАГ 5.1: Ищем в базе данных
    Optional<IdempotencyRecord> existing = idempotencyRepository.findByKey(idempotencyKey);
    
    if (existing.isEmpty()) {
        // Запроса с таким ключом нет - это первый раз
        return Optional.empty();  // Идём дальше
    }
    
    IdempotencyRecord record = existing.get();
    
    // ✅ ШАГ 5.2: Проверяем хеш
    if (!record.getRequestHash().equals(requestHash)) {
        // 🚨 КОНФЛИКТ! Кто-то пытается использовать тот же ключ для другого запроса
        throw new IllegalStateException("Idempotency key conflict!");
    }
    
    // ✅ ШАГ 5.3: Проверяем статус
    if ("COMPLETED".equals(record.getStatus())) {
        // Запрос уже обработан, возвращаем кешированный результат
        return Optional.of(record.getResponseJson());
    }
    
    // Запрос в процессе обработки (PENDING)
    return Optional.empty();
}
```

**Пример работы:**

```sql
-- Первый запрос
idempotency_key: "pay_001"
request_hash: "abc123"
status: "PENDING" → "COMPLETED"
response_json: {"transaction_id": "tx_123", "status": "SUCCESS"}

-- Второй запрос (дубликат)
idempotency_key: "pay_001"  // Тот же ключ
request_hash: "abc123"      // Тот же хеш
→ Возвращаем: {"transaction_id": "tx_123", "status": "SUCCESS"}
→ Запись в журнал НЕ делаем!
```

---

### Шаг 6: Запись в Журнал (САМАЯ ВАЖНАЯ ЧАСТЬ!)

**Файл**: `ledger-service/src/main/java/com/ledger/journal/service/JournalWriterService.java`

**Это сердце всей системы!** Здесь происходит запись в immutable журнал.

```java
@Transactional(isolation = Isolation.SERIALIZABLE)  // 🔒 SERIALIZABLE!
protected void writeJournalEntryWithRetry(TransferCommand command) {
    
    // ✅ ШАГ 6.1: Открываем транзакцию с SERIALIZABLE изоляцией
    // Это самый строгий уровень изоляции в PostgreSQL
    // Гарантирует, что никакие другие транзакции не смогут "влезть" между нашими записями
    
    UUID transactionId = UUID.fromString(command.getTransactionId());
    
    // ✅ ШАГ 6.2: Записываем DEBIT (списание)
    JournalEntry debitEntry = JournalEntry.builder()
        .transactionId(transactionId)
        .idempotencyKey(command.getIdempotencyKey())
        .accountId(command.getFromAccount())  // Со счета Alice
        .entryType(EntryType.DEBIT)           // DEBIT = списание
        .amount(command.getAmount())          // 100.00
        .currency(command.getCurrency())      // USD
        .build();
    
    long debitOffset = journalRepository.insertEntry(debitEntry);
    // offset = 1001 (например)
    
    // ✅ ШАГ 6.3: Записываем CREDIT (пополнение)
    JournalEntry creditEntry = JournalEntry.builder()
        .transactionId(transactionId)
        .idempotencyKey(command.getIdempotencyKey())
        .accountId(command.getToAccount())    // На счет Bob
        .entryType(EntryType.CREDIT)          // CREDIT = пополнение
        .amount(command.getAmount())          // 100.00
        .currency(command.getCurrency())      // USD
        .build();
    
    long creditOffset = journalRepository.insertEntry(creditEntry);
    // offset = 1002
    
    // ✅ ШАГ 6.4: Обновляем статус идемпотентности
    idempotencyService.markCompleted(command.getIdempotencyKey(), response);
    
    // ✅ ШАГ 6.5: Публикуем событие "Транзакция завершена"
    publishLedgerPostedEvent(command, new long[]{debitOffset, creditOffset});
    
    // ✅ ШАГ 6.6: Коммитим транзакцию
    // PostgreSQL автоматически закоммитит при выходе из метода
}
```

**В SQL это выглядит так:**

```sql
-- Начало транзакции
BEGIN TRANSACTION ISOLATION LEVEL SERIALIZABLE;

-- Вставка 1: DEBIT (Alice теряет $100)
INSERT INTO ledger_journal (
    offset,         -- 1001 (автоматически из sequence)
    transaction_id, -- 'tx_12345'
    account_id,     -- 'alice_account'
    entry_type,     -- 'DEBIT'
    amount,         -- 100.00
    currency        -- 'USD'
) VALUES (...);

-- Вставка 2: CREDIT (Bob получает $100)
INSERT INTO ledger_journal (
    offset,         -- 1002 (следующий из sequence)
    transaction_id, -- 'tx_12345' (тот же!)
    account_id,     -- 'bob_account'
    entry_type,     -- 'CREDIT'
    amount,         -- 100.00
    currency        -- 'USD'
) VALUES (...);

-- Коммит
COMMIT;
```

**Результат в таблице:**

```
ledger_journal
+--------+----------------+--------------+------------+--------+----------+
| offset | transaction_id | account_id   | entry_type | amount | currency |
+--------+----------------+--------------+------------+--------+----------+
| 1001   | tx_12345       | alice_account| DEBIT      | 100.00 | USD      |
| 1002   | tx_12345       | bob_account  | CREDIT     | 100.00 | USD      |
+--------+----------------+--------------+------------+--------+----------+
```

---

### 🔒 Почему SERIALIZABLE Важен?

**Сценарий без SERIALIZABLE:**

```
Время | Транзакция A           | Транзакция B
------|------------------------|------------------------
T1    | BEGIN                  |
T2    | SELECT MAX(offset)     | BEGIN
T3    | → offset = 1000        | SELECT MAX(offset)
T4    |                        | → offset = 1000 (!)
T5    | INSERT offset=1001     |
T6    |                        | INSERT offset=1001 (!) 💥 Дубликат!
T7    | COMMIT                 |
T8    |                        | COMMIT
```

**С SERIALIZABLE:**

```
Время | Транзакция A           | Транзакция B
------|------------------------|------------------------
T1    | BEGIN SERIALIZABLE     |
T2    | SELECT MAX(offset)     | BEGIN SERIALIZABLE
T3    | → offset = 1000        | SELECT MAX(offset)
T4    |                        | 🔒 WAIT (заблокирован)
T5    | INSERT offset=1001     |
T6    | COMMIT                 |
T7    |                        | 🔄 RETRY (serialization conflict)
T8    |                        | BEGIN SERIALIZABLE
T9    |                        | SELECT MAX(offset)
T10   |                        | → offset = 1001
T11   |                        | INSERT offset=1002 ✅
T12   |                        | COMMIT
```

**Итог**: SERIALIZABLE гарантирует, что offset всегда уникальный и последовательный (gap-free).

---

### Шаг 7: PostgreSQL WAL и Debezium

**Что происходит после INSERT?**

PostgreSQL записывает изменение в **WAL (Write-Ahead Log)** - это как "черный ящик" самолета, который записывает ВСЕ изменения.

```
PostgreSQL WAL:
[T1] BEGIN TRANSACTION
[T2] INSERT INTO ledger_journal ... offset=1001
[T3] INSERT INTO ledger_journal ... offset=1002
[T4] COMMIT
```

**Debezium** - это "шпион", который читает WAL и публикует изменения в Kafka:

```java
// Debezium превращает INSERT в JSON
{
  "op": "c",  // c = create (INSERT)
  "after": {
    "offset": 1001,
    "transaction_id": "tx_12345",
    "account_id": "alice_account",
    "entry_type": "DEBIT",
    "amount": "100.00",
    "currency": "USD"
  },
  "source": {
    "ts_ms": 1733057890123,
    "txId": 12345
  }
}
```

**Kafka Topic**: `ledger.public.ledger_journal`

---

### Шаг 8: Balance Projection Обновляет Балансы

**Файл**: `balance-projection/src/main/java/com/ledger/balance/consumer/JournalCdcConsumer.java`

```java
@KafkaListener(topics = "ledger.public.ledger_journal")
public void consume(String message) {
    
    // ✅ ШАГ 8.1: Парсим CDC событие от Debezium
    JsonNode root = objectMapper.readTree(message);
    JsonNode after = root.get("payload").get("after");
    
    JournalCdcEvent event = parseJournalEntry(after);
    // event.offset = 1001
    // event.accountId = "alice_account"
    // event.entryType = "DEBIT"
    // event.amount = "100.00"
    
    // ✅ ШАГ 8.2: Обновляем баланс
    balanceProjectionService.processJournalEvent(event);
}
```

**Файл**: `balance-projection/src/main/java/com/ledger/balance/service/BalanceProjectionService.java`

```java
@Transactional
public void processJournalEvent(JournalCdcEvent event) {
    
    // ✅ ШАГ 8.1: Вычисляем дельту баланса
    BigDecimal balanceDelta = calculateBalanceDelta(event);
    // Для DEBIT: delta = -100.00 (уменьшаем)
    // Для CREDIT: delta = +100.00 (увеличиваем)
    
    // ✅ ШАГ 8.2: Получаем текущий баланс
    Optional<AccountBalance> current = balanceRepository.findByAccountId(event.getAccountId());
    
    if (current.isEmpty()) {
        // Первая транзакция для этого аккаунта
        balanceRepository.insertBalance(event.getAccountId(), balanceDelta, event.getCurrency(), event.getOffset());
        return;
    }
    
    AccountBalance balance = current.get();
    
    // ✅ ШАГ 8.3: Проверяем идемпотентность (offset)
    if (balance.getLastOffset() >= event.getOffset()) {
        // Мы уже обработали это событие!
        return;  // Skip
    }
    
    // ✅ ШАГ 8.4: Обновляем баланс с оптимистичной блокировкой
    boolean updated = balanceRepository.updateBalance(
        event.getAccountId(),
        balanceDelta,          // +100 или -100
        event.getCurrency(),
        event.getOffset(),     // 1001
        balance.getVersion()   // 5 (текущая версия)
    );
    
    if (!updated) {
        // Кто-то другой обновил баланс одновременно с нами
        throw new RuntimeException("Version conflict, will retry");
    }
}
```

**SQL Запрос:**

```sql
-- Обновление баланса Alice (DEBIT -100)
UPDATE account_balances
SET balance = balance + (-100.00),  -- 1000 - 100 = 900
    last_offset = 1001,
    updated_at = NOW(),
    version = version + 1            -- 5 → 6
WHERE account_id = 'alice_account'
  AND version = 5                    -- Оптимистичная блокировка
  AND last_offset < 1001;            -- Идемпотентность

-- Если version изменился (кто-то другой обновил) → 0 rows affected → Retry
```

**Результат:**

```
account_balances
+--------------+---------+----------+-------------+---------+
| account_id   | balance | currency | last_offset | version |
+--------------+---------+----------+-------------+---------+
| alice_account| 900.00  | USD      | 1001        | 6       |
| bob_account  | 600.00  | USD      | 1002        | 4       |
+--------------+---------+----------+-------------+---------+
```

---

## Глубокое Погружение в Каждый Компонент

### 1. Double-Entry Bookkeeping (Двойная Запись)

**Это основа всей бухгалтерии с 15 века!**

**Правило**: Каждая транзакция создает ДВЕ записи:
- **DEBIT** (списание) - уменьшает баланс
- **CREDIT** (пополнение) - увеличивает баланс

**Пример:**

```
Перевод $100 от Alice к Bob:

1. DEBIT  alice_account  $100  (Alice теряет)
2. CREDIT bob_account    $100  (Bob получает)

Сумма DEBIT = Сумма CREDIT → Баланс системы = 0 ✅
```

**Проверка целостности:**

```sql
-- Для каждой транзакции сумма DEBIT должна равняться сумме CREDIT
SELECT 
    transaction_id,
    SUM(CASE WHEN entry_type = 'DEBIT' THEN amount ELSE 0 END) as total_debit,
    SUM(CASE WHEN entry_type = 'CREDIT' THEN amount ELSE 0 END) as total_credit,
    SUM(CASE WHEN entry_type = 'DEBIT' THEN amount ELSE -amount END) as balance
FROM ledger_journal
GROUP BY transaction_id;

-- Результат:
-- transaction_id | total_debit | total_credit | balance
-- tx_12345       | 100.00      | 100.00       | 0.00    ✅
```

**Вычисление баланса:**

```sql
-- Баланс Alice = все CREDIT минус все DEBIT
SELECT 
    account_id,
    SUM(CASE WHEN entry_type = 'CREDIT' THEN amount ELSE 0 END) -
    SUM(CASE WHEN entry_type = 'DEBIT' THEN amount ELSE 0 END) as balance
FROM ledger_journal
WHERE account_id = 'alice_account'
GROUP BY account_id;
```

---

### 2. Idempotency (Идемпотентность)

**Определение**: Операция идемпотентна, если её можно выполнить много раз с тем же результатом.

**Примеры:**

```
Идемпотентная операция:
SET x = 5
SET x = 5  (повтор)
SET x = 5  (еще раз)
→ Результат: x = 5 (всегда)

НЕидемпотентная операция:
x = x + 1  → x = 6
x = x + 1  (повтор) → x = 7 (!)
x = x + 1  (еще раз) → x = 8 (!!)
→ Результат зависит от количества вызовов
```

**Наша реализация:**

```java
// Таблица idempotency_store
idempotency_key | request_hash | response_json | status
pay_001         | abc123       | {...}         | COMPLETED

// Алгоритм:
1. Получили запрос с key = "pay_001"
2. Проверили в базе:
   - Ключ существует? → Да
   - Хеш совпадает? → Да
   - Статус = COMPLETED? → Да
3. Вернули response_json из кеша
4. Запись в журнал НЕ делаем!
```

**Сценарий: Двойной клик**

```
T1: User нажал кнопку "Оплатить"
    → idempotency_key: "pay_001"
    → Запрос обрабатывается...

T2: User нетерпеливо нажал еще раз
    → idempotency_key: "pay_001" (тот же!)
    → Система проверяет idempotency_store
    → Находит "pay_001" со статусом PENDING
    → Возвращает "В обработке..."

T3: Первый запрос завершился
    → Статус: COMPLETED
    → response_json: {"status": "SUCCESS"}

T4: Третий клик (параноик!)
    → idempotency_key: "pay_001"
    → Система находит COMPLETED
    → Возвращает кешированный результат
    → Платеж сделан ОДИН РАЗ! ✅
```

---

### 3. SERIALIZABLE Isolation

**Уровни изоляции в PostgreSQL:**

```
1. READ UNCOMMITTED - Читает незакоммиченные данные (грязное чтение)
   ⚠️ Может прочитать данные, которые потом откатятся!

2. READ COMMITTED - Читает только закоммиченные данные
   ⚠️ Может прочитать разные значения в одной транзакции!

3. REPEATABLE READ - Видит снимок данных на момент начала транзакции
   ⚠️ Phantom reads (новые строки могут появиться)!

4. SERIALIZABLE - Полная изоляция
   ✅ Гарантирует, что транзакции выполняются как будто последовательно
```

**Пример Phantom Read (без SERIALIZABLE):**

```sql
-- Транзакция A (REPEATABLE READ)
BEGIN;
SELECT COUNT(*) FROM ledger_journal WHERE account_id = 'alice';
-- Результат: 10 записей

-- Транзакция B (параллельно)
BEGIN;
INSERT INTO ledger_journal (...) VALUES (...);  -- Новая запись для Alice
COMMIT;

-- Транзакция A (продолжение)
SELECT COUNT(*) FROM ledger_journal WHERE account_id = 'alice';
-- Результат: 10 (REPEATABLE READ) или 11 (READ COMMITTED)?
-- С REPEATABLE READ: 10 (но потом можем вставить дубликат offset!)
-- С SERIALIZABLE: конфликт → RETRY
```

**Как работает SERIALIZABLE:**

PostgreSQL отслеживает все чтения и записи:

```
Транзакция A:
READ: ledger_journal WHERE offset > 1000  → reads [1001, 1002]
WRITE: INSERT offset=1003

Транзакция B (параллельно):
READ: ledger_journal WHERE offset > 1000  → reads [1001, 1002]
WRITE: INSERT offset=1003

PostgreSQL видит:
- Обе транзакции прочитали одни и те же строки
- Обе хотят вставить новую строку
- Это конфликт!

Решение:
- Первая закоммитилась → OK
- Вторая получит: ERROR: could not serialize access
- Вторая делает RETRY → читает [1001, 1002, 1003] → вставляет 1004
```

---

### 4. Change Data Capture (CDC)

**Что такое WAL?**

Write-Ahead Log - это "предварительный журнал" PostgreSQL:

```
Клиент отправляет: INSERT INTO users VALUES (...)
                              ↓
PostgreSQL пишет в WAL:   [INSERT users id=123]  (сначала!)
                              ↓
PostgreSQL пишет на диск: [Файл данных users.dat]
                              ↓
Клиент получает: OK
```

**Почему так?**

Если сервер упадет ПОСЛЕ записи в WAL, но ДО записи на диск:
- При перезапуске PostgreSQL прочитает WAL
- И "доделает" все незавершенные операции
- Данные не потеряются! ✅

**Debezium читает WAL:**

```
WAL Stream:
[BEGIN txid=12345]
[INSERT ledger_journal offset=1001 account=alice type=DEBIT amount=100]
[INSERT ledger_journal offset=1002 account=bob type=CREDIT amount=100]
[COMMIT txid=12345]

Debezium превращает в Kafka:
Topic: ledger.public.ledger_journal
Message 1: {op: "c", after: {offset: 1001, account: "alice", ...}}
Message 2: {op: "c", after: {offset: 1002, account: "bob", ...}}
```

**Почему CDC лучше чем опрос?**

```
Традиционный подход (polling):
while (true) {
    SELECT * FROM ledger_journal WHERE created_at > last_check;
    sleep(5 seconds);
}
Проблемы:
- Задержка 5 секунд
- Лишние SELECT запросы
- Можем пропустить строки, если вставились между проверками

CDC подход:
PostgreSQL → Debezium → Kafka → Consumer
Преимущества:
- Real-time (< 100ms)
- Нет лишних SELECT
- Гарантированная доставка
```

---

### 5. SAGA Pattern - Компенсация

**Сценарий**: Что если после списания с Alice произошла ошибка?

```
✅ ШАГ 1: DEBIT alice -$100 (выполнен)
❌ ШАГ 2: CREDIT bob +$100 (ошибка!)

Проблема: У Alice списали деньги, но Bob не получил!
```

**Решение: Compensating Transaction**

```
1. Обнаружили ошибку
2. Создали компенсирующую транзакцию:
   - DEBIT bob $0 (т.к. не успели зачислить)
   - CREDIT alice +$100 (возврат денег)
3. Журнал теперь содержит:
   offset | transaction_id | account | type   | amount
   1001   | tx_original    | alice   | DEBIT  | 100
   1002   | tx_compensate  | alice   | CREDIT | 100
   
   Баланс Alice: -100 + 100 = 0 (как было) ✅
```

**Код компенсации:**

```java
public void compensateTransfer(
    String sagaId,
    String originalTransactionId,
    String fromAccount,  // alice
    String toAccount,    // bob
    String amount) {     // 100
    
    // Создаем ОБРАТНУЮ транзакцию:
    // Оригинал: DEBIT alice, CREDIT bob
    // Компенсация: DEBIT bob, CREDIT alice (наоборот!)
    
    long[] offsets = journalRepository.insertDoubleEntry(
        UUID.randomUUID(),
        "COMP_" + originalIdempotencyKey,
        "Compensation: " + reason,
        toAccount,    // DEBIT bob (отменяем CREDIT)
        fromAccount,  // CREDIT alice (отменяем DEBIT)
        amount,
        currency,
        "COMPENSATION"
    );
    
    // Логируем в compensation_log
    logCompensation(sagaId, originalTransactionId, offsets);
}
```

---

## Почему Это Так Сложно?

### Проблемы Распределенных Систем

**1. Сетевые Ошибки**

```
Client → API: "Перевести $100"
             ↓ [Timeout]
API → Kafka: ???? (отправилось или нет?)

Решение: Idempotency key
Client повторяет запрос → система понимает, что это дубликат
```

**2. Частичные Отказы**

```
✅ Записали DEBIT
🔥 Сервер упал
❓ Записали ли CREDIT?

Решение: Транзакция (SERIALIZABLE)
Либо обе записи, либо ни одной (atomicity)
```

**3. Конкурентный Доступ**

```
1000 пользователей одновременно делают переводы
→ Конфликты offset
→ Дублирующиеся ID
→ Lost updates

Решение: SERIALIZABLE + Retry + Gap-free sequence
```

**4. Eventual Consistency**

```
Журнал: Записано offset=1001, 1002
Балансы: Еще не обновились (CDC задержка ~100ms)

User: "Почему баланс не изменился?"

Решение: UI показывает "Обрабатывается..."
```

---

## Часто Задаваемые Вопросы

### Q1: Зачем Kafka, если можно напрямую в базу?

**Без Kafka:**
```
Client → API → Database → API → Client
         ⏳ Ждём 2-5 секунд
```

**С Kafka:**
```
Client → API → Client ("Принято!")
              ↓
            Kafka → Обработка в фоне
```

**Преимущества:**
- API не блокируется
- Можно обрабатывать миллионы запросов
- Если Ledger Service упал → сообщения не потеряются (в Kafka)
- Можно добавить новые сервисы без изменения API

---

### Q2: Почему нельзя просто UPDATE balance?

**Проблема с UPDATE:**

```sql
-- Наивный подход
UPDATE accounts SET balance = balance - 100 WHERE id = 'alice';
UPDATE accounts SET balance = balance + 100 WHERE id = 'bob';
```

**Что не так:**
1. **Нет истории** - не знаем, откуда взялся баланс
2. **Нельзя откатить** - UPDATE перезаписал старое значение
3. **Нет аудита** - кто, когда, зачем изменил баланс?
4. **Lost updates** - если два UPDATE параллельно:
   ```
   T1: balance = 1000 - 100 = 900
   T2: balance = 1000 - 50 = 950  (потеряли первый UPDATE!)
   ```

**С Ledger Journal:**
```sql
-- Всегда INSERT (никогда UPDATE)
INSERT INTO ledger_journal (account, type, amount) VALUES ('alice', 'DEBIT', 100);
INSERT INTO ledger_journal (account, type, amount) VALUES ('bob', 'CREDIT', 100);

-- История сохранена:
SELECT * FROM ledger_journal WHERE account = 'alice' ORDER BY offset;
-- offset | type   | amount | timestamp
-- 1      | CREDIT | 1000   | 2024-01-01 (начальный баланс)
-- 1001   | DEBIT  | 100    | 2024-12-01 (наш перевод)
-- ...    | ...    | ...    | ...

-- Баланс можно пересчитать в любой момент:
SELECT SUM(CASE WHEN type='CREDIT' THEN amount ELSE -amount END) as balance
FROM ledger_journal WHERE account = 'alice';
```

---

### Q3: Что если Debezium отстал?

**Сценарий:**

```
T1: Запись в журнал: offset=1001, 1002
T2: Клиент проверяет баланс → еще старый (CDC не успел)
T3: Через 100ms CDC обновил баланс → новый баланс
```

**Решения:**

1. **UI показывает статус "Обрабатывается"**
   ```javascript
   if (transaction.status === 'PENDING') {
     showSpinner("Обновление баланса...");
   }
   ```

2. **Читаем баланс из журнала (source of truth)**
   ```sql
   -- Вместо чтения account_balances (проекция)
   -- Читаем напрямую из ledger_journal:
   SELECT calculate_balance('alice');
   ```

3. **WebSocket для real-time обновлений**
   ```
   Debezium → Kafka → WebSocket Service → Client
   Client получает событие: "Баланс обновлен!"
   ```

---

### Q4: Как работает Retry при SERIALIZABLE?

**Код:**

```java
int attempt = 0;
while (attempt < MAX_RETRIES) {
    try {
        attempt++;
        writeJournalEntry();  // SERIALIZABLE
        return;  // Успех!
    } catch (CannotAcquireLockException e) {
        // Serialization conflict
        if (attempt >= MAX_RETRIES) {
            throw new RuntimeException("Max retries exceeded");
        }
        // Exponential backoff
        Thread.sleep(100 * attempt);  // 100ms, 200ms, 300ms
    }
}
```

**Что происходит:**

```
Попытка 1:
BEGIN SERIALIZABLE
INSERT offset=1001  → Конфликт! (кто-то другой уже вставил)
ROLLBACK
Sleep 100ms

Попытка 2:
BEGIN SERIALIZABLE
INSERT offset=1002  → Снова конфликт!
ROLLBACK
Sleep 200ms

Попытка 3:
BEGIN SERIALIZABLE
INSERT offset=1003  → Успех! ✅
COMMIT
```

---

### Q5: Как проверить, что система работает правильно?

**Инварианты (условия, которые ВСЕГДА должны быть true):**

```sql
-- 1. Для каждой транзакции DEBIT = CREDIT
SELECT transaction_id, 
       SUM(CASE WHEN entry_type='DEBIT' THEN amount ELSE 0 END) as debits,
       SUM(CASE WHEN entry_type='CREDIT' THEN amount ELSE 0 END) as credits
FROM ledger_journal
GROUP BY transaction_id
HAVING debits != credits;
-- Должно вернуть 0 строк!

-- 2. Нет пропусков в offset
SELECT offset, offset - LAG(offset) OVER (ORDER BY offset) as gap
FROM ledger_journal
WHERE gap IS NOT NULL AND gap != 1;
-- Должно вернуть 0 строк!

-- 3. Баланс из journal = баланс из projection
SELECT 
    j.account_id,
    SUM(CASE WHEN j.entry_type='CREDIT' THEN j.amount ELSE -j.amount END) as journal_balance,
    b.balance as projection_balance,
    ABS(journal_balance - projection_balance) as diff
FROM ledger_journal j
JOIN account_balances b ON j.account_id = b.account_id
GROUP BY j.account_id, b.balance
HAVING diff > 0.01;  -- Больше 1 цента = ошибка!
-- Должно вернуть 0 строк!
```

---

## 🎯 Итоговая Схема

```
┌─────────────────────────────────────────────────────────────────┐
│                         ПОЛЬЗОВАТЕЛЬ                            │
│                    "Перевести $100 Бобу"                        │
└────────────────────────┬────────────────────────────────────────┘
                         │ HTTP POST
                         ▼
┌─────────────────────────────────────────────────────────────────┐
│                      PAYMENTS API                               │
│  1. Валидация (amount > 0?)                                     │
│  2. Генерация ID (transaction_id, command_id)                   │
│  3. Хеш запроса (SHA-256)                                       │
│  4. Отправка в Kafka                                            │
│  5. Ответ клиенту: "ACCEPTED" (асинхронно!)                     │
└────────────────────────┬────────────────────────────────────────┘
                         │ Kafka Topic: payments.transfer.command
                         ▼
┌─────────────────────────────────────────────────────────────────┐
│                          KAFKA                                  │
│  - Хранит сообщения на диске                                    │
│  - Гарантирует порядок (в партиции)                             │
│  - Можно читать повторно                                        │
└────────────────────────┬────────────────────────────────────────┘
                         │ Consumer
                         ▼
┌─────────────────────────────────────────────────────────────────┐
│                     LEDGER SERVICE                              │
│  1. Получить сообщение из Kafka                                 │
│  2. Проверить идемпотентность (дубликат?)                       │
│  3. Открыть транзакцию SERIALIZABLE                             │
│  4. INSERT DEBIT (alice, -$100)  → offset=1001                  │
│  5. INSERT CREDIT (bob, +$100)   → offset=1002                  │
│  6. Обновить idempotency_store                                  │
│  7. COMMIT                                                      │
│  8. Publish event: "ledger.posted"                              │
└────────────────────────┬────────────────────────────────────────┘
                         │
                    ┌────┴────┐
                    │         │
                    ▼         ▼
         ┌──────────────┐  ┌─────────────────┐
         │  PostgreSQL  │  │   PostgreSQL    │
         │     WAL      │→ │     Debezium    │
         │  (изменения) │  │   (читает WAL)  │
         └──────────────┘  └────────┬────────┘
                                    │
                                    ▼
                         ┌──────────────────────┐
                         │       Kafka          │
                         │  (CDC события)       │
                         │  ledger.public.      │
                         │  ledger_journal      │
                         └──────────┬───────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────┐
│                   BALANCE PROJECTION                            │
│  1. Получить CDC событие                                        │
│  2. Парсить JSON (offset, account, type, amount)                │
│  3. Проверить offset (уже обработали?)                          │
│  4. Вычислить дельту:                                           │
│     DEBIT → delta = -amount                                     │
│     CREDIT → delta = +amount                                    │
│  5. UPDATE account_balances                                     │
│     SET balance = balance + delta                               │
│     WHERE version = current_version  (оптимистичная блокировка) │
│  6. Если конфликт → RETRY                                       │
└─────────────────────────────────────────────────────────────────┘
                         │
                         ▼
┌─────────────────────────────────────────────────────────────────┐
│                    POSTGRESQL                                   │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │ ledger_journal (source of truth)                        │   │
│  │ offset | tx_id | account | type   | amount | currency  │   │
│  │ 1001   | tx_1  | alice   | DEBIT  | 100.00 | USD       │   │
│  │ 1002   | tx_1  | bob     | CREDIT | 100.00 | USD       │   │
│  └─────────────────────────────────────────────────────────┘   │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │ account_balances (projection)                           │   │
│  │ account | balance | last_offset | version               │   │
│  │ alice   | 900.00  | 1001        | 6                     │   │
│  │ bob     | 600.00  | 1002        | 4                     │   │
│  └─────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
```

---

## 🚀 Что Дальше?

1. **Запустите систему**: `docker-compose up -d`
2. **Отправьте тестовый перевод**: См. QUICKSTART.md
3. **Откройте Kafka UI**: http://localhost:8080
4. **Посмотрите в базу данных**: `docker exec -it ledger-postgres psql -U ledger_user -d ledger_db`
5. **Изучите код**: Начните с `PaymentController.java`
6. **Запустите тесты**: `mvn test`
7. **Попробуйте сломать**: Отправьте 1000 параллельных запросов
8. **Изучите метрики**: http://localhost:9090

---

**Поздравляю! Теперь вы понимаете, как работает платежная система уровня Stripe! 🎉**

# 🧪 Часть 4: Полное Руководство по Тестированию

[← Назад к оглавлению](./COMPLETE_GUIDE_INDEX.md)

---

## 📋 Содержание

1. [Введение в Тестирование](#введение-в-тестирование)
2. [Ручное Тестирование](#ручное-тестирование)
3. [Unit Тесты](#unit-тесты)
4. [Integration Тесты](#integration-тесты)
5. [Нагрузочное Тестирование](#нагрузочное-тестирование)
6. [Автоматизация Тестирования](#автоматизация-тестирования)
7. [Интерпретация Результатов](#интерпретация-результатов)

---

## 1. Введение в Тестирование

### Зачем тестировать?

Наше приложение - это **финансовая система**, где ошибки могут привести к:
- ❌ Потере денег клиентов
- ❌ Несогласованности балансов
- ❌ Дублированию транзакций
- ❌ Недоступности сервиса

Поэтому мы используем **пирамиду тестирования**:

```
        /\
       /E2E\          10% - End-to-End тесты
      /------\
     /  INT   \       20% - Integration тесты
    /----------\
   /   UNIT     \     70% - Unit тесты
  /--------------\
```

### Типы тестов в нашем приложении:

| Тип теста | Что проверяем | Инструменты | Частота запуска |
|-----------|---------------|-------------|-----------------|
| **Unit** | Отдельные функции и классы | JUnit, Mockito | При каждом коммите |
| **Integration** | Взаимодействие с БД, Kafka | Spring Boot Test, Testcontainers | Перед merge |
| **Load** | Производительность под нагрузкой | Gatling | Еженедельно |
| **Manual** | Общая функциональность | curl, Postman | При разработке |

---

## 2. Ручное Тестирование

### 2.1 Подготовка

**Шаг 1: Убедитесь, что все сервисы запущены**

```bash
# Проверка статуса всех подов
kubectl get pods -n ledger-platform

# Должны быть в статусе Running:
# payments-api-xxx
# ledger-service-xxx
# balance-projection-xxx
# postgres-xxx
# kafka-xxx
# zookeeper-xxx
```

**Шаг 2: Проверка health endpoints**

```bash
# Payments API
curl http://localhost:8081/actuator/health
# Ожидаем: {"status":"UP"}

# Ledger Service
curl http://localhost:8082/actuator/health
# Ожидаем: {"status":"UP"}

# Balance Projection
curl http://localhost:8083/actuator/health
# Ожидаем: {"status":"UP"}
```

---

### 2.2 Тест 1: Простой Перевод Денег

**Что проверяем:** Базовый сценарий успешного перевода

**Шаг 1: Отправляем запрос на перевод**

```bash
curl -X POST http://localhost:8081/api/v1/payments/transfer \
  -H "Content-Type: application/json" \
  -d '{
    "idempotency_key": "test-001",
    "from_account": "ACC001",
    "to_account": "ACC002",
    "amount": 100.00,
    "currency": "USD",
    "description": "Test transfer #1"
  }'
```

**Ожидаемый ответ:**
```json
{
  "transaction_id": "123e4567-e89b-12d3-a456-426614174000",
  "status": "ACCEPTED",
  "message": "Transfer request accepted for processing"
}
```

**HTTP Status:** `202 ACCEPTED`

**Шаг 2: Проверяем запись в ledger**

```bash
# Подключаемся к PostgreSQL
kubectl exec -it postgres-0 -n ledger-platform -- psql -U ledger_user -d ledger_db

# Проверяем журнал
SELECT
  transaction_id,
  account_id,
  entry_type,
  amount,
  description,
  created_at
FROM journal_entries
WHERE idempotency_key = 'test-001'
ORDER BY created_at;
```

**Ожидаемый результат:**
```
transaction_id  | account_id | entry_type | amount | description
----------------|------------|------------|--------|-------------
123e4567...     | ACC001     | DEBIT      | 100.00 | Transfer to ACC002
123e4567...     | ACC002     | CREDIT     | 100.00 | Transfer from ACC001
```

**Шаг 3: Проверяем баланс**

```bash
curl http://localhost:8083/api/v1/balance/ACC001
curl http://localhost:8083/api/v1/balance/ACC002
```

**Ожидаемый результат:**
- ACC001: баланс уменьшился на 100
- ACC002: баланс увеличился на 100

---

### 2.3 Тест 2: Идемпотентность

**Что проверяем:** Повторный запрос с тем же idempotency_key не создает дубликат

**Шаг 1: Повторяем тот же запрос**

```bash
# ТОЧНО ТОТ ЖЕ запрос, что и раньше
curl -X POST http://localhost:8081/api/v1/payments/transfer \
  -H "Content-Type: application/json" \
  -d '{
    "idempotency_key": "test-001",
    "from_account": "ACC001",
    "to_account": "ACC002",
    "amount": 100.00,
    "currency": "USD",
    "description": "Test transfer #1"
  }'
```

**Ожидаемый результат:**
```json
{
  "transaction_id": "123e4567-e89b-12d3-a456-426614174000",
  "status": "ALREADY_PROCESSED",
  "message": "This request was already processed"
}
```

**HTTP Status:** `200 OK`

**Шаг 2: Проверяем, что дубликата НЕТ**

```sql
-- В базе должно быть ровно 2 записи (DEBIT + CREDIT)
SELECT COUNT(*)
FROM journal_entries
WHERE idempotency_key = 'test-001';

-- Ожидаем: 2 (а не 4!)
```

**✅ Критерий успеха:** Баланс НЕ изменился при повторном запросе

---

### 2.4 Тест 3: Недостаточно Средств

**Что проверяем:** Система корректно обрабатывает ошибку нехватки средств

**Шаг 1: Пытаемся перевести больше, чем есть**

```bash
curl -X POST http://localhost:8081/api/v1/payments/transfer \
  -H "Content-Type: application/json" \
  -d '{
    "idempotency_key": "test-insufficient-001",
    "from_account": "ACC001",
    "to_account": "ACC002",
    "amount": 999999.00,
    "currency": "USD",
    "description": "Test insufficient funds"
  }'
```

**Ожидаемый ответ:**
```json
{
  "transaction_id": "...",
  "status": "FAILED",
  "error": "INSUFFICIENT_FUNDS",
  "message": "Account ACC001 has insufficient funds"
}
```

**HTTP Status:** `400 BAD REQUEST` или `422 UNPROCESSABLE ENTITY`

**Шаг 2: Проверяем компенсацию**

```sql
-- Проверяем статус транзакции
SELECT status, compensation_executed
FROM transactions
WHERE idempotency_key = 'test-insufficient-001';

-- Ожидаем:
-- status: COMPENSATED
-- compensation_executed: true
```

**✅ Критерий успеха:** Транзакция откачена, балансы не изменились

---

### 2.5 Тест 4: Несуществующий Счет

**Что проверяем:** Валидация существования счетов

```bash
curl -X POST http://localhost:8081/api/v1/payments/transfer \
  -H "Content-Type: application/json" \
  -d '{
    "idempotency_key": "test-invalid-account-001",
    "from_account": "INVALID_ACCOUNT",
    "to_account": "ACC002",
    "amount": 50.00,
    "currency": "USD",
    "description": "Test invalid account"
  }'
```

**Ожидаемый ответ:**
```json
{
  "error": "ACCOUNT_NOT_FOUND",
  "message": "Account INVALID_ACCOUNT does not exist"
}
```

**HTTP Status:** `404 NOT FOUND`

---

## 3. Unit Тесты

### 3.1 Структура Unit Тестов

Unit тесты находятся в:
```
payments-api/src/test/java/
ledger-service/src/test/java/
balance-projection/src/test/java/
```

### 3.2 Пример: Тест Сервиса Ledger

**Файл:** `ledger-service/src/test/java/com/ledger/service/LedgerServiceTest.java`

```java
@ExtendWith(MockitoExtension.class)
class LedgerServiceTest {

    @Mock
    private JournalEntryRepository journalRepository;

    @Mock
    private IdempotencyRepository idempotencyRepo;

    @Mock
    private KafkaTemplate<String, Object> kafkaTemplate;

    @InjectMocks
    private LedgerService ledgerService;

    @Test
    @DisplayName("Should create double-entry for valid transfer")
    void shouldCreateDoubleEntry() {
        // Given
        TransferCommand command = TransferCommand.builder()
            .transactionId(UUID.randomUUID())
            .fromAccount("ACC001")
            .toAccount("ACC002")
            .amount(BigDecimal.valueOf(100))
            .build();

        // When
        ledgerService.processTransfer(command);

        // Then
        verify(journalRepository, times(2)).save(any(JournalEntry.class));
        verify(kafkaTemplate).send(eq("ledger.posted"), any());
    }

    @Test
    @DisplayName("Should reject duplicate idempotency key")
    void shouldRejectDuplicate() {
        // Given
        String idempotencyKey = "duplicate-key";
        when(idempotencyRepo.existsByKey(idempotencyKey)).thenReturn(true);

        TransferCommand command = TransferCommand.builder()
            .idempotencyKey(idempotencyKey)
            .build();

        // When & Then
        assertThrows(DuplicateRequestException.class, () -> {
            ledgerService.processTransfer(command);
        });
    }

    @Test
    @DisplayName("Should compensate on insufficient funds")
    void shouldCompensateOnInsufficientFunds() {
        // Given
        TransferCommand command = createCommandWithInsufficientFunds();

        // When
        ledgerService.processTransfer(command);

        // Then
        verify(kafkaTemplate).send(
            eq("ledger.compensation.request"),
            any(CompensationCommand.class)
        );
    }
}
```

### 3.3 Запуск Unit Тестов

**Запуск всех тестов:**
```bash
mvn test
```

**Запуск тестов конкретного модуля:**
```bash
mvn test -pl ledger-service
mvn test -pl payments-api
mvn test -pl balance-projection
```

**Запуск конкретного теста:**
```bash
mvn test -Dtest=LedgerServiceTest#shouldCreateDoubleEntry
```

**С покрытием кода (JaCoCo):**
```bash
mvn clean test jacoco:report

# Отчет будет в:
# target/site/jacoco/index.html
```

---

## 4. Integration Тесты

### 4.1 Что такое Integration Тесты?

Integration тесты проверяют взаимодействие компонентов:
- 🔗 Сервис + PostgreSQL
- 🔗 Сервис + Kafka
- 🔗 Полный flow через все сервисы

Мы используем **Testcontainers** для запуска реальных зависимостей в Docker.

### 4.2 Пример Integration Теста

**Файл:** `ledger-service/src/test/java/com/ledger/integration/LedgerIntegrationTest.java`

```java
@SpringBootTest
@Testcontainers
@TestPropertySource(properties = {
    "spring.kafka.bootstrap-servers=${kafka.bootstrapServers}"
})
class LedgerIntegrationTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:15")
        .withDatabaseName("test_ledger")
        .withUsername("test")
        .withPassword("test");

    @Container
    static KafkaContainer kafka = new KafkaContainer(
        DockerImageName.parse("confluentinc/cp-kafka:7.4.0")
    );

    @Autowired
    private LedgerService ledgerService;

    @Autowired
    private JournalEntryRepository journalRepo;

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Test
    @Transactional
    void shouldProcessTransferEndToEnd() {
        // Given: Create test accounts
        createAccount("ACC001", BigDecimal.valueOf(1000));
        createAccount("ACC002", BigDecimal.valueOf(500));

        TransferCommand command = TransferCommand.builder()
            .transactionId(UUID.randomUUID())
            .idempotencyKey("integration-test-001")
            .fromAccount("ACC001")
            .toAccount("ACC002")
            .amount(BigDecimal.valueOf(100))
            .currency("USD")
            .build();

        // When: Process transfer
        ledgerService.processTransfer(command);

        // Then: Verify double-entry
        List<JournalEntry> entries = journalRepo
            .findByIdempotencyKey("integration-test-001");

        assertThat(entries).hasSize(2);
        assertThat(entries)
            .extracting(JournalEntry::getEntryType)
            .containsExactlyInAnyOrder(EntryType.DEBIT, EntryType.CREDIT);

        // And: Verify Kafka event published
        ConsumerRecord<String, Object> record =
            consumeFromTopic("ledger.posted", 5000);
        assertThat(record).isNotNull();
    }

    @Test
    void shouldHandleCompensationFlow() {
        // Test compensation scenario
        // ...
    }
}
```

### 4.3 Запуск Integration Тестов

```bash
# Запуск всех integration тестов
mvn verify

# С Docker required
mvn verify -Pintegration-tests

# Только integration тесты (без unit)
mvn verify -DskipUnitTests=true
```

---

## 5. Нагрузочное Тестирование

### 5.1 Обзор Нагрузочных Тестов

Мы используем **Gatling** - мощный инструмент для load testing на Scala.

**Типы тестов:**

| Тест | Цель | Длительность | Когда использовать |
|------|------|--------------|-------------------|
| **Spike** | Проверка на внезапные всплески | 3 минуты | Тестирование circuit breaker, pool exhaustion |
| **Stress** | Поиск breaking point | 12 минут | Определение максимальной пропускной способности |
| **Load** | Обычная нагрузка | 10 минут | Baseline производительности |
| **Idempotency** | Проверка идемпотентности | 5 минут | Валидация защиты от дубликатов |

---

### 5.2 Spike Test - Внезапные Всплески

**Что проверяет:**
- Circuit breaker открывается при перегрузке?
- Connection pool exhaustion handling
- GC поведение под memory pressure
- Bulkhead isolation (если настроен)

**Профиль нагрузки:**
```scala
setUp(
  spikeScenario.inject(
    constantUsersPerSec(10).during(30.seconds),  // Baseline
    atOnceUsers(500),                             // SPIKE!
    nothingFor(5.seconds),                        // Recovery
    constantUsersPerSec(20).during(30.seconds),  // Normal
    atOnceUsers(300)                              // Spike 2
  )
)
```

**Запуск:**
```bash
./run-load-tests.sh spike
```

**Ожидаемые результаты:**
- ✅ Success rate: **>70%** (допускаются отказы при spike)
- ✅ p99 latency: **<10 секунд**
- ✅ System recovers after spike

**Анализ:**
```bash
# Смотрим отчет
firefox load-tests/target/gatling/*/index.html

# Ключевые метрики:
# - Active Users (график пиков)
# - Response Time Distribution
# - Requests per Second
# - Error Rate Timeline
```

---

### 5.3 Stress Test - Постепенная Нагрузка

**Что проверяет:**
- Maximum sustainable throughput
- Optimal connection pool size
- GC behavior under sustained load
- Когда начинаются timeouts
- Memory allocation breaking point

**Профиль нагрузки:**
```scala
setUp(
  mixedWorkload.inject(
    // Phase 1: Baseline (10 req/sec)
    constantUsersPerSec(10).during(1.minute),

    // Phase 2: Moderate (50 req/sec)
    rampUsersPerSec(10).to(50).during(1.minute),
    constantUsersPerSec(50).during(2.minutes),

    // Phase 3: High (100 req/sec)
    rampUsersPerSec(50).to(100).during(1.minute),
    constantUsersPerSec(100).during(2.minutes),

    // Phase 4: Very High (200 req/sec)
    rampUsersPerSec(100).to(200).during(1.minute),
    constantUsersPerSec(200).during(2.minutes),

    // Phase 5: Extreme (400 req/sec) - expect failures
    rampUsersPerSec(200).to(400).during(1.minute),
    constantUsersPerSec(400).during(1.minute),

    // Phase 6: Cool down
    rampUsersPerSec(400).to(50).during(1.minute)
  )
)
```

**Запуск:**
```bash
./run-load-tests.sh stress
```

**Ожидаемые результаты:**
- ✅ Success rate: **>80%** overall
- ✅ p95 latency: **<5 секунд**
- ✅ Find breaking point (когда errors начинаются)

**Анализ breaking point:**
```bash
# Смотрим на какой фазе начались ошибки
grep "KO=" load-tests/target/gatling/*/simulation.log

# Если ошибки начались на Phase 4 (200 req/sec):
# - Maximum throughput: ~180 req/sec
# - Need to optimize or scale horizontally
```

---

### 5.4 Load Test - Рабочая Нагрузка

**Что проверяет:**
- Baseline производительности
- Стабильность при обычной нагрузке
- Metrics для мониторинга

**Профиль нагрузки:**
```scala
setUp(
  standardLoad.inject(
    rampUsersPerSec(1).to(50).during(2.minutes),
    constantUsersPerSec(50).during(5.minutes),
    rampUsersPerSec(50).to(10).during(2.minutes)
  )
)
```

**Запуск:**
```bash
./run-load-tests.sh load
```

**Ожидаемые результаты:**
- ✅ Success rate: **>99%**
- ✅ p95 latency: **<500ms**
- ✅ p99 latency: **<1000ms**

---

### 5.5 Idempotency Test - Проверка Идемпотентности

**Что проверяет:**
- Повторные запросы не создают дубликаты
- Redis кеш работает корректно
- Race conditions handled

**Сценарий:**
```scala
val idempotencyTest = scenario("Idempotency Test")
  .exec { session =>
    // Use same idempotency key for 10 requests
    session.set("idem_key", s"idem-${Random.nextInt(100)}")
  }
  .repeat(10) {
    exec(
      http("Duplicate Request")
        .post("/api/v1/payments/transfer")
        .body(StringBody(session => s"""{
          "idempotency_key": "${session("idem_key").as[String]}",
          "from_account": "ACC001",
          "to_account": "ACC002",
          "amount": 50.00,
          "currency": "USD"
        }"""))
        .check(status.in(200, 202))
    )
  }
```

**Запуск:**
```bash
./run-load-tests.sh idempotency
```

**Ожидаемые результаты:**
- ✅ Первый запрос: HTTP 202 ACCEPTED
- ✅ Последующие запросы: HTTP 200 OK (already processed)
- ✅ В базе только 1 транзакция на каждый idempotency_key

---

### 5.6 Quick Test - Быстрая Проверка

**Когда использовать:**
- Перед коммитом
- После изменения кода
- Перед деплоем

**Что включает:**
- Spike test (3 минуты)
- Stress test (12 минут)
- **Итого:** ~15 минут

**Запуск:**
```bash
./run-load-test-with-metrics.sh quick
```

**Что происходит:**
1. Собирает baseline метрики
2. Запускает spike test
3. Собирает метрики после spike
4. Ждет 30 секунд (recovery)
5. Запускает stress test
6. Собирает метрики после stress
7. Генерирует отчет для LLM анализа

**Результат:**
```
metrics-reports/
├── baseline_YYYYMMDD_HHMMSS.txt
├── spike_YYYYMMDD_HHMMSS.txt
├── stress_YYYYMMDD_HHMMSS.txt
└── llm_analysis_YYYYMMDD_HHMMSS.txt  <- Отправьте в ChatGPT/Claude
```

---

### 5.7 All Tests - Полный Набор

**Когда использовать:**
- Перед release
- Еженедельно (CI/CD)
- После значительных изменений

**Запуск:**
```bash
./run-load-test-with-metrics.sh all
```

**Длительность:** ~40 минут

**Что включает:**
1. Load test (10 мин)
2. Spike test (3 мин)
3. Stress test (12 мин)
4. Idempotency test (5 мин)
5. Сбор метрик после каждого теста

---

## 6. Автоматизация Тестирования

### 6.1 CI/CD Pipeline (GitHub Actions)

**Файл:** `.github/workflows/tests.yml`

```yaml
name: Tests

on:
  push:
    branches: [ main, develop ]
  pull_request:
    branches: [ main ]

jobs:
  unit-tests:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3
      - name: Set up JDK 17
        uses: actions/setup-java@v3
        with:
          java-version: '17'
      - name: Run Unit Tests
        run: mvn test
      - name: Upload Coverage
        uses: codecov/codecov-action@v3

  integration-tests:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3
      - name: Set up JDK 17
        uses: actions/setup-java@v3
      - name: Start Docker
        run: docker-compose up -d postgres kafka
      - name: Run Integration Tests
        run: mvn verify -Pintegration-tests
      - name: Cleanup
        run: docker-compose down

  load-tests:
    runs-on: ubuntu-latest
    if: github.event_name == 'push' && github.ref == 'refs/heads/main'
    steps:
      - uses: actions/checkout@v3
      - name: Deploy to Test Environment
        run: ./deploy-test-env.sh
      - name: Run Load Tests
        run: ./run-load-tests.sh quick
      - name: Upload Gatling Reports
        uses: actions/upload-artifact@v3
        with:
          name: gatling-reports
          path: load-tests/target/gatling/
```

### 6.2 Pre-commit Hook

**Файл:** `.git/hooks/pre-commit`

```bash
#!/bin/bash

echo "Running pre-commit tests..."

# Run unit tests
mvn test -q
if [ $? -ne 0 ]; then
    echo "❌ Unit tests failed. Commit aborted."
    exit 1
fi

# Run code formatting check
mvn spotless:check -q
if [ $? -ne 0 ]; then
    echo "❌ Code formatting check failed. Run: mvn spotless:apply"
    exit 1
fi

echo "✅ All pre-commit checks passed!"
exit 0
```

**Установка:**
```bash
chmod +x .git/hooks/pre-commit
```

### 6.3 Scheduled Tests (Cron)

**Файл:** `cron/nightly-tests.sh`

```bash
#!/bin/bash

# Nightly full test suite
# Run at 2 AM every night

LOG_DIR="/var/log/ledger-tests"
DATE=$(date +%Y%m%d)

echo "Starting nightly tests - $DATE"

# 1. Run all load tests
./run-load-test-with-metrics.sh all > "$LOG_DIR/load-tests-$DATE.log" 2>&1

# 2. Generate report
./generate-test-report.sh > "$LOG_DIR/report-$DATE.html"

# 3. Send email if tests failed
if [ $? -ne 0 ]; then
    echo "Tests failed!" | mail -s "Nightly Tests Failed - $DATE" team@example.com
fi

# 4. Archive old logs (keep last 30 days)
find "$LOG_DIR" -name "*.log" -mtime +30 -delete
```

**Добавление в cron:**
```bash
crontab -e

# Add:
0 2 * * * /path/to/cron/nightly-tests.sh
```

---

## 7. Интерпретация Результатов

### 7.1 Gatling HTML Report

После запуска теста откройте:
```
load-tests/target/gatling/gatling-TIMESTAMP/index.html
```

**Ключевые секции:**

#### Global Statistics
```
Successful requests: 10,000 (100%)
Failed requests: 0 (0%)
Mean response time: 45ms
95th percentile: 120ms
99th percentile: 350ms
```

**Как читать:**
- ✅ **Success rate > 99%** - отлично
- ⚠️ **95% < 1sec** - приемлемо
- ❌ **99% > 5sec** - проблема

#### Response Time Distribution
```
< 50ms:  ████████████████ 65%
< 100ms: ███████ 25%
< 200ms: ██ 8%
< 500ms: ■ 2%
> 500ms:  <1%
```

**Интерпретация:**
- Большинство запросов должны быть < 100ms
- Длинный "хвост" (tail latency) указывает на проблемы

#### Requests per Second
```
         │
1000 ────┤     ╱╲
         │    ╱  ╲
 500 ────┤   ╱    ╲___
         │  ╱         ╲
   0 ────┴──────────────
        0  30  60  90 120
```

**Что смотреть:**
- Пики совпадают с spike сценариями?
- System держит нагрузку стабильно?

---

### 7.2 Анализ Метрик Prometheus

**Открываем метрики:**
```bash
cat metrics-reports/spike_YYYYMMDD_HHMMSS.txt
```

**JVM Memory:**
```
Heap Used (MB):        219 MB
Heap Max (MB):         1024 MB
Heap Utilization (%):  21.4%
```

**Интерпретация:**
- ✅ **21% utilization** - heap oversized, можно уменьшить
- ⚠️ **> 70%** - нужно увеличить heap
- ❌ **> 90%** - GC thrashing, critical!

**GC Metrics:**
```
GC Pause Max (seconds): 0.065
GC Pause Avg (seconds): 0.055
GC Rate (pauses/sec):   0.1
GC Overhead (%):        0.038%
```

**Интерпретация:**
- ✅ **Max pause < 100ms** - отлично (G1GC)
- ✅ **Overhead < 1%** - GC не проблема
- ❌ **Overhead > 5%** - GC tuning required

**HTTP Metrics:**
```
Request Rate (req/sec): 150
Latency p50 (ms):       42
Latency p95 (ms):       156
Latency p99 (ms):       380
Error Rate (errors/sec): 0.5
Error Percentage (%):   0.3%
```

**Интерпретация:**
- ✅ **p95 < 200ms** - хорошая производительность
- ⚠️ **Error rate < 1%** - приемлемо для spike test
- ❌ **Error rate > 5%** - system unstable

**Connection Pool:**
```
Active Connections:     8
Idle Connections:       2
Pending Connections:    0
Total Connections:      10
Max Pool Size:          20
Pool Utilization (%):   50%
```

**Интерпретация:**
- ✅ **Pending = 0** - pool не исчерпан
- ⚠️ **Utilization > 80%** - нужно увеличить pool
- ❌ **Pending > 0** - pool exhaustion!

---

### 7.3 LLM-Assisted Analysis

**Шаг 1: Отправьте отчет в LLM**

```bash
cat metrics-reports/llm_analysis_*.txt | xclip -selection clipboard
```

**Шаг 2: Используйте промпт:**

```
Analyze these performance metrics from a payment platform load test
and provide optimization recommendations for:

1. JVM Heap Size (-Xms, -Xmx)
2. Garbage Collector (G1GC tuning or switch to ZGC)
3. HikariCP Connection Pool (min, max, timeout)
4. HTTP Timeouts (connection, read, write)
5. Resilience4j Circuit Breaker settings

Provide concrete configuration values ready to use in:
- application.yml
- Dockerfile (JVM args)

Current JVM: -Xms512m -Xmx1024m -XX:+UseG1GC
Current Pool: max=10, min=10, timeout=30000ms

Test results:
[PASTE METRICS HERE]
```

**Шаг 3: Применяем рекомендации**

Пример ответа LLM:
```yaml
# application.yml
spring:
  datasource:
    hikari:
      maximum-pool-size: 20        # Increased from 10
      minimum-idle: 5              # Decreased from 10
      connection-timeout: 30000
      leak-detection-threshold: 60000  # Added

# Dockerfile
ENV JAVA_OPTS="-Xms256m -Xmx512m -XX:+UseG1GC -XX:MaxGCPauseMillis=100"
```

---

### 7.4 Сравнение Результатов

**Создайте baseline:**
```bash
# Первый прогон
./run-load-tests.sh quick
mv load-tests/target/gatling/gatling-* results/baseline/

# После оптимизации
./run-load-tests.sh quick
mv load-tests/target/gatling/gatling-* results/optimized/
```

**Сравните:**
```bash
# p95 latency
grep "95th percentile" results/baseline/simulation.log
grep "95th percentile" results/optimized/simulation.log

# Success rate
grep "percentage of successful" results/baseline/simulation.log
grep "percentage of successful" results/optimized/simulation.log
```

**Таблица сравнения:**

| Метрика | Baseline | Optimized | Улучшение |
|---------|----------|-----------|-----------|
| p95 latency | 350ms | 120ms | **-66%** 🎉 |
| p99 latency | 1200ms | 380ms | **-68%** 🎉 |
| Throughput | 120 req/sec | 180 req/sec | **+50%** 🎉 |
| Error rate | 2.5% | 0.3% | **-88%** 🎉 |
| Heap usage | 85% | 45% | **-47%** 🎉 |

---

## 8. Checklist: Готовность к Production

Перед деплоем в production убедитесь:

### Unit Tests
- [ ] Покрытие кода > 70%
- [ ] Все критические бизнес-логика покрыта тестами
- [ ] Тесты проходят < 2 минут

### Integration Tests
- [ ] Все интеграции протестированы
- [ ] Testcontainers работают корректно
- [ ] Rollback scenarios протестированы

### Load Tests
- [ ] Spike test: success rate > 70%
- [ ] Stress test: success rate > 80%
- [ ] Load test: success rate > 99%
- [ ] p95 latency < 500ms
- [ ] p99 latency < 2000ms
- [ ] Breaking point известен (max throughput)

### Monitoring
- [ ] Prometheus метрики собираются
- [ ] Grafana дашборды настроены
- [ ] Alerts configured
- [ ] JVM profiling data collected

### Configuration
- [ ] JVM heap optimized
- [ ] Connection pool sized correctly
- [ ] Timeouts configured
- [ ] Circuit breakers enabled
- [ ] Rate limiters configured

---

## 9. Полезные Команды

### Быстрая Диагностика

```bash
# Проверить, что все работает
curl http://localhost:8081/actuator/health

# Посмотреть метрики
curl http://localhost:8081/actuator/prometheus | grep jvm_memory

# Проверить Kafka топики
kubectl exec -it kafka-0 -n ledger-platform -- \
  kafka-topics --list --bootstrap-server localhost:9092

# Проверить логи
kubectl logs -f payments-api-xxx -n ledger-platform

# Проверить базу
kubectl exec -it postgres-0 -n ledger-platform -- \
  psql -U ledger_user -d ledger_db -c "SELECT COUNT(*) FROM journal_entries;"
```

### Очистка Тестовых Данных

```bash
# Очистить тестовые транзакции
kubectl exec -it postgres-0 -n ledger-platform -- \
  psql -U ledger_user -d ledger_db -c \
  "DELETE FROM journal_entries WHERE idempotency_key LIKE 'test-%';"

# Очистить Redis кеш
kubectl exec -it redis-0 -n ledger-platform -- redis-cli FLUSHDB

# Очистить Kafka топики (ОСТОРОЖНО!)
kubectl exec -it kafka-0 -n ledger-platform -- \
  kafka-topics --delete --topic payments.transfer.command \
  --bootstrap-server localhost:9092
```

---

## 10. Следующие Шаги

✅ **Вы изучили:**
- Все типы тестирования
- Как запускать и интерпретировать результаты
- Автоматизацию и CI/CD
- Анализ метрик

➡️ **Следующий раздел:** [Часть 5: Мониторинг и Оптимизация →](./05_MONITORING_AND_OPTIMIZATION.md)

---

[← Назад к оглавлению](./COMPLETE_GUIDE_INDEX.md)

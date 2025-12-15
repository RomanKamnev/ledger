# 📊 Часть 5: Мониторинг и Оптимизация

## Содержание
- [Архитектура Мониторинга](#архитектура-мониторинга)
- [Prometheus Метрики](#prometheus-метрики)
- [Grafana Dashboards](#grafana-dashboards)
- [JVM Profiling с JFR](#jvm-profiling-с-jfr)
- [Оптимизация JVM](#оптимизация-jvm)
- [Оптимизация Connection Pool](#оптимизация-connection-pool)
- [LLM-Assisted Optimization](#llm-assisted-optimization)
- [Production Readiness](#production-readiness)

---

## Архитектура Мониторинга

### Общая Схема

```
┌──────────────────────┐
│  Spring Boot Apps    │
│  - Payments API      │
│  - Ledger Service    │──► /actuator/prometheus (metrics)
│  - Balance Projection│──► /actuator/health (health checks)
└──────────────────────┘
           │
           │ HTTP Scrape (every 15s)
           ▼
    ┌──────────────┐
    │  Prometheus  │──► Time-series database
    │  Port 9090   │──► Alerting rules
    └──────────────┘
           │
           │ PromQL queries
           ▼
    ┌──────────────┐
    │   Grafana    │──► Dashboards & visualization
    │   Port 3000  │──► User: admin / admin
    └──────────────┘
```

### Компоненты

**1. Micrometer (встроен в Spring Boot)**
- Автоматический сбор JVM метрик
- Кастомные бизнес метрики
- Экспорт в Prometheus формат

**2. Prometheus**
- Хранение time-series данных
- Scraping каждые 15 секунд
- Alerting rules (15 настроенных алертов)

**3. Grafana**
- Визуализация метрик
- Dashboards (готовые + кастомные)
- Alerts и notifications

**4. Java Flight Recorder (JFR)**
- Continuous profiling (< 1% overhead)
- CPU, memory, threads, I/O
- Heap dumps при OOM

---

## Prometheus Метрики

### Доступ к Метрикам

```bash
# Все метрики в Prometheus формате
curl http://localhost:8082/actuator/prometheus

# Вывод:
# jvm_memory_used_bytes{area="heap",id="G1 Eden Space"} 524288000.0
# jvm_memory_max_bytes{area="heap",id="G1 Old Gen"} 1073741824.0
# ledger_journal_entries_total 12345.0
# http_server_requests_seconds_count{uri="/api/v1/payments/transfer"} 2345.0

# Все доступные метрики (JSON)
curl http://localhost:8082/actuator/metrics | jq

# Конкретная метрика
curl http://localhost:8082/actuator/metrics/jvm.memory.used | jq
```

### 1. JVM Метрики (Автоматические)

#### Heap Memory

**Основные метрики:**
```promql
# Использованная heap память (bytes)
jvm_memory_used_bytes{area="heap"}

# Максимальная heap память (bytes)
jvm_memory_max_bytes{area="heap"}

# Процент использования
(jvm_memory_used_bytes{area="heap"} / jvm_memory_max_bytes{area="heap"}) * 100

# Отдельные pool'ы
jvm_memory_used_bytes{area="heap", id="G1 Eden Space"}
jvm_memory_used_bytes{area="heap", id="G1 Survivor Space"}
jvm_memory_used_bytes{area="heap", id="G1 Old Gen"}
```

**Пример значений:**
```
jvm_memory_used_bytes{area="heap", id="G1 Eden Space"} = 0
jvm_memory_used_bytes{area="heap", id="G1 Survivor Space"} = 26000000  (24.8 MB)
jvm_memory_used_bytes{area="heap", id="G1 Old Gen"} = 36000000  (34.4 MB)
jvm_memory_max_bytes{area="heap"} = 1073741824  (1024 MB)

Итого: ~60 MB / 1024 MB = 5.8% utilization
```

**Grafana Panel (Heap Usage):**
```json
{
  "title": "Heap Memory Usage",
  "targets": [
    {
      "expr": "jvm_memory_used_bytes{area='heap'} / 1024 / 1024",
      "legendFormat": "Used (MB)"
    },
    {
      "expr": "jvm_memory_max_bytes{area='heap'} / 1024 / 1024",
      "legendFormat": "Max (MB)"
    }
  ],
  "yaxis": { "label": "Memory (MB)" }
}
```

---

#### Garbage Collection

**Основные метрики:**
```promql
# Количество GC событий за 5 минут
rate(jvm_gc_pause_seconds_count[5m])

# Средняя длительность GC паузы
rate(jvm_gc_pause_seconds_sum[5m]) / rate(jvm_gc_pause_seconds_count[5m])

# P99 GC pause time
histogram_quantile(0.99, rate(jvm_gc_pause_seconds_bucket[5m]))

# Максимальная GC пауза
jvm_gc_pause_seconds_max

# Процент времени в GC (должен быть < 5%)
rate(jvm_gc_pause_seconds_sum[5m]) * 100

# Allocation rate (bytes/sec)
rate(jvm_gc_memory_allocated_bytes_total[5m])

# Promotion rate (bytes/sec переходящие в Old Gen)
rate(jvm_gc_memory_promoted_bytes_total[5m])
```

**Пример значений:**
```
GC Count: 11 паuz
Max Pause: 65 ms
Avg Pause: 55 ms
Total GC Time: 605 ms
GC Overhead: 0.038%

Allocation Rate: ~10 MB/s
Promotion Rate: ~100 KB/s
```

**Интерпретация:**
- ✅ GC overhead < 1% - отлично!
- ✅ Max pause 65ms - очень хорошо для G1GC
- ✅ Low promotion rate - объекты умирают в Young Gen

**Алерты:**
```yaml
# prometheus-alerts.yml
- alert: HighGCPauseTime
  expr: jvm_gc_pause_seconds_max > 0.2
  for: 5m
  annotations:
    summary: "GC pause > 200ms"
    description: "Max GC pause: {{ $value }}s"

- alert: HighGCOverhead
  expr: rate(jvm_gc_pause_seconds_sum[5m]) > 0.05
  annotations:
    summary: "GC overhead > 5%"
```

---

#### Threads

```promql
# Живые потоки
jvm_threads_live_threads

# Daemon потоки
jvm_threads_daemon_threads

# Пиковое количество
jvm_threads_peak_threads

# Состояния потоков
jvm_threads_states_threads{state="runnable"}
jvm_threads_states_threads{state="blocked"}
jvm_threads_states_threads{state="waiting"}
jvm_threads_states_threads{state="timed-waiting"}
```

**Что искать:**
- Рост `blocked` threads - возможны блокировки
- Рост `waiting` threads - ожидание на мониторах
- Постоянный рост `live_threads` - возможная утечка потоков

---

### 2. Бизнес Метрики (Кастомные)

#### Ledger Service

**Journal Entries:**
```promql
# Общее количество записей
ledger_journal_entries_total

# Скорость записи (entries/sec)
rate(ledger_journal_entries_total[1m])

# Transactions per second (деим на 2: DEBIT + CREDIT)
rate(ledger_journal_entries_total[1m]) / 2
```

**Idempotency Hits:**
```promql
# Повторные запросы (дубликаты)
ledger_idempotency_hits_total

# Rate of duplicates
rate(ledger_idempotency_hits_total[5m])

# Процент дубликатов
(rate(ledger_idempotency_hits_total[5m]) / rate(ledger_journal_entries_total[5m])) * 100
```

**SERIALIZABLE Conflicts:**
```promql
# Конфликты с retry
ledger_retries_total{reason="serialization_conflict"}

# Conflicts per minute
rate(ledger_retries_total[5m]) * 60
```

**Алерт:**
```yaml
- alert: HighSerializationConflictRate
  expr: rate(ledger_retries_total{reason="serialization_conflict"}[5m]) * 60 > 10
  annotations:
    summary: "Более 10 SERIALIZABLE конфликтов в минуту"
    action: "Уменьшить concurrency в thread pool"
```

**Write Latency:**
```promql
# P50
histogram_quantile(0.50, rate(ledger_journal_write_time_bucket[5m]))

# P95
histogram_quantile(0.95, rate(ledger_journal_write_time_bucket[5m]))

# P99
histogram_quantile(0.99, rate(ledger_journal_write_time_bucket[5m]))

# Average
rate(ledger_journal_write_time_sum[5m]) / rate(ledger_journal_write_time_count[5m])
```

---

### 3. HTTP Метрики

```promql
# Requests per second
rate(http_server_requests_seconds_count{uri="/api/v1/payments/transfer"}[1m])

# P95 latency
histogram_quantile(0.95, rate(http_server_requests_seconds_bucket{uri="/api/v1/payments/transfer"}[5m]))

# Success rate
rate(http_server_requests_seconds_count{status=~"2..", uri="/api/v1/payments/transfer"}[5m]) /
rate(http_server_requests_seconds_count{uri="/api/v1/payments/transfer"}[5m]) * 100

# Error rate (4xx + 5xx)
rate(http_server_requests_seconds_count{status=~"4..|5..", uri="/api/v1/payments/transfer"}[5m])
```

---

### 4. Kafka Метрики

**Consumer Lag:**
```promql
# Максимальный lag (messages)
kafka_consumer_fetch_manager_records_lag_max

# Records consumed per second
rate(kafka_consumer_fetch_manager_records_consumed_total[1m])

# Fetch latency
kafka_consumer_fetch_manager_fetch_latency_avg
```

**Алерты:**
```yaml
- alert: HighKafkaConsumerLag
  expr: kafka_consumer_fetch_manager_records_lag_max > 1000
  annotations:
    summary: "Consumer lag > 1000 messages"

- alert: ModerateKafkaConsumerLag
  expr: kafka_consumer_fetch_manager_records_lag_max > 500
```

---

### 5. Database Metrics (HikariCP)

```promql
# Active connections
hikaricp_connections_active{pool="HikariPool-1"}

# Idle connections
hikaricp_connections_idle{pool="HikariPool-1"}

# Pending threads (waiting for connection)
hikaricp_connections_pending{pool="HikariPool-1"}

# Total connections
hikaricp_connections{pool="HikariPool-1"}

# Pool utilization (%)
(hikaricp_connections_active / hikaricp_connections) * 100

# Connection acquisition time
hikaricp_connections_acquire_seconds

# Connection timeout count
hikaricp_connections_timeout_total
```

**Алерт:**
```yaml
- alert: HighConnectionPoolUtilization
  expr: (hikaricp_connections_active / hikaricp_connections) * 100 > 90
  annotations:
    summary: "Connection pool > 90% utilized"
```

---

### 6. Resilience4j Metrics

**Circuit Breaker:**
```promql
# State (0=CLOSED, 1=OPEN, 2=HALF_OPEN)
resilience4j_circuitbreaker_state{name="kafka-producer"}

# Failure rate (%)
resilience4j_circuitbreaker_failure_rate{name="kafka-producer"}

# Slow call rate (%)
resilience4j_circuitbreaker_slow_call_rate{name="kafka-producer"}
```

**Алерт:**
```yaml
- alert: CircuitBreakerOpen
  expr: resilience4j_circuitbreaker_state{name="kafka-producer", state="open"} == 1
  annotations:
    summary: "Circuit breaker OPEN - Kafka недоступна"
```

**Rate Limiter:**
```promql
# Available permissions
resilience4j_ratelimiter_available_permissions{name="payment-api"}

# Waiting threads (backpressure indicator)
resilience4j_ratelimiter_waiting_threads{name="payment-api"}
```

**Bulkhead:**
```promql
# Available concurrent calls
resilience4j_bulkhead_available_concurrent_calls{name="payment-operations"}

# Max allowed
resilience4j_bulkhead_max_allowed_concurrent_calls{name="payment-operations"}
```

---

## Grafana Dashboards

### Доступ к Grafana

```
URL: http://localhost:3000
Login: admin
Password: admin
```

### Dashboard 1: JVM Overview

**Создание:**
1. Grafana → Dashboards → New Dashboard
2. Add Panel

**Panel 1: Heap Memory Usage**
```promql
jvm_memory_used_bytes{area="heap"} / 1024 / 1024
jvm_memory_max_bytes{area="heap"} / 1024 / 1024
```

**Panel 2: GC Pause Times (P99)**
```promql
histogram_quantile(0.99, rate(jvm_gc_pause_seconds_bucket[5m])) * 1000
```
Unit: milliseconds

**Panel 3: Thread Count**
```promql
jvm_threads_live_threads
```

**Panel 4: CPU Usage**
```promql
process_cpu_usage * 100
```
Unit: percent

### Dashboard 2: Business Metrics

**Panel 1: Transactions Per Second**
```promql
rate(ledger_journal_entries_total[1m]) / 2
```

**Panel 2: Write Latency Percentiles**
```promql
# Legend: P50
histogram_quantile(0.50, rate(ledger_journal_write_time_bucket[5m])) * 1000

# Legend: P95
histogram_quantile(0.95, rate(ledger_journal_write_time_bucket[5m])) * 1000

# Legend: P99
histogram_quantile(0.99, rate(ledger_journal_write_time_bucket[5m])) * 1000
```

**Panel 3: Idempotency Hit Rate**
```promql
rate(ledger_idempotency_hits_total[5m]) * 60
```
Unit: hits per minute

**Panel 4: SERIALIZABLE Conflicts**
```promql
rate(ledger_retries_total{reason="serialization_conflict"}[5m]) * 60
```

### Dashboard 3: Connection Pool & Threads

**Panel 1: HikariCP Utilization**
```promql
(hikaricp_connections_active / hikaricp_connections) * 100
```
Thresholds:
- Green: 0-70%
- Yellow: 71-90%
- Red: 91-100%

**Panel 2: Thread Pool Queue Depth**
```promql
executor_queued_tasks{name="kafka.consumer.executor"}
```
Thresholds:
- Green: 0-20
- Yellow: 21-40
- Red: 41-50 (CallerRunsPolicy активен)

**Panel 3: Active Threads**
```promql
executor_active_threads{name="kafka.consumer.executor"}
```

---

### Импорт Готового Dashboard

```
1. Dashboards → Import
2. Import via grafana.com
3. Dashboard ID: 4701 (JVM Micrometer)
4. Select datasource: Prometheus
5. Import
```

Этот dashboard включает:
- JVM Memory (Heap, Non-Heap, Buffer Pools)
- GC Statistics
- Threads
- Classes
- CPU
- File Descriptors

---

## JVM Profiling с JFR

### Что Такое JFR?

**Java Flight Recorder (JFR)** - встроенный профилировщик JVM:
- Минимальные накладные расходы (< 1%)
- Continuous profiling в production
- CPU, memory, threads, I/O, GC

### Конфигурация JFR в Проекте

**Все сервисы настроены с JFR:**

```bash
# Ledger Service (Dockerfile)
-XX:StartFlightRecording=\
  disk=true,\
  dumponexit=true,\
  filename=/app/jfr/ledger-service-recording.jfr,\
  maxsize=500m,\
  maxage=2h,\
  settings=profile

-XX:FlightRecorderOptions=stackdepth=128
```

**Параметры:**
- `disk=true` - запись на диск
- `dumponexit=true` - сохранить при остановке JVM
- `maxsize=500m` - максимальный размер файла
- `maxage=2h` - circular buffer (хранить последние 2 часа)
- `settings=profile` - детальное профилирование

### Доступ к Recordings

**Через Docker volumes:**
```bash
# Recordings доступны локально:
./jfr-recordings/payments-api/payments-api-recording.jfr
./jfr-recordings/ledger-service/ledger-service-recording.jfr
./jfr-recordings/balance-projection/balance-projection-recording.jfr

# Heap dumps (при OOM)
./heap-dumps/ledger-service/ledger-service-heap-dump.hprof

# GC logs
./logs/ledger-service/gc-ledger-service.log
```

**Копирование из контейнера:**
```bash
# JFR recording
docker cp ledger-service:/app/jfr/ledger-service-recording.jfr ./

# Heap dump
docker cp ledger-service:/app/heapdumps/ledger-service-heap-dump.hprof ./
```

### On-Demand Recording

```bash
# 1. Найти PID процесса в контейнере
docker exec ledger-service jcmd
# Output: 1 /app/app.jar

# 2. Создать recording на 60 секунд
docker exec ledger-service jcmd 1 JFR.start \
  name=profiling-session \
  duration=60s \
  filename=/app/jfr/on-demand.jfr \
  settings=profile

# 3. Проверить статус
docker exec ledger-service jcmd 1 JFR.check

# 4. Остановить раньше времени
docker exec ledger-service jcmd 1 JFR.stop name=profiling-session

# 5. Dump текущего recording
docker exec ledger-service jcmd 1 JFR.dump \
  name=ledger-service-recording \
  filename=/app/jfr/snapshot.jfr

# 6. Скопировать
docker cp ledger-service:/app/jfr/on-demand.jfr ./
```

### Анализ с JDK Mission Control

**Установка:**
```bash
# macOS
brew install --cask jdk-mission-control

# Linux - скачать tar.gz с oracle.com
```

**Открытие Recording:**
1. Запустить: `jmc`
2. File → Open File → выбрать .jfr
3. Analyze вкладки:
   - **Automated Analysis Results** - рекомендации
   - **Memory** - heap usage, GC events
   - **Threads** - блокировки, deadlocks
   - **Code** - hot methods (CPU bottlenecks)
   - **I/O** - file и socket I/O

**Ключевые Insights:**

**1. CPU Profiling (Code → Hot Methods):**
```
Method                                  Self Time  Total Time
----------------------------------------------------------
com.ledger.service.writeToJournal()       35%        45%
org.postgresql.jdbc.execute()             20%        25%
com.fasterxml.jackson.parse()             15%        18%
```

**Действия:**
- Оптимизировать методы с высоким Self Time
- Проверить database N+1 queries
- Оптимизировать JSON serialization

**2. Memory Leak Detection:**

**Симптомы:**
- Heap usage постоянно растет
- Частые Full GC, но память не освобождается

**Анализ:**
1. Memory → Garbage Collections
   - Проверить частоту Old Gen GC
2. Memory → Allocation by Class
   - Найти классы с максимальной аллокацией

**Дополнительно - Heap Dump:**
```bash
# Создать heap dump
docker exec ledger-service jcmd 1 GC.heap_dump /app/heapdumps/investigation.hprof

# Скопировать
docker cp ledger-service:/app/heapdumps/investigation.hprof ./

# Анализировать в Eclipse MAT
# 1. Leak Suspects Report
# 2. Histogram - сортировать по Retained Heap
# 3. Dominator Tree - кто держит ссылки
```

**3. Thread Contention:**

**Symptoms:**
- Низкая пропускная способность
- CPU не загружен

**Анализ:**
1. Threads → Monitor Wait
2. Threads → Lock Instances
3. Найти блокировки с высоким wait time

**Пример:**
```
Monitor                             Wait Count  Total Wait Time
--------------------------------------------------------------
ReentrantLock (IdempotencyStore)       5,432       45s
```

**Действия:**
- Уменьшить область synchronized блоков
- Использовать более granular locks
- Проверить connection pool size

---

## Оптимизация JVM

### Анализ Текущих Метрик

**Проблема:**
> Heap использование всего 5.8% (60 MB / 1024 MB)
> Можно уменьшить heap для экономии ресурсов

**Текущие настройки:**
```bash
-Xms512m   # Initial heap
-Xmx1024m  # Maximum heap
-XX:+UseG1GC
```

**Метрики из Prometheus:**
```
jvm_memory_used_bytes{id="G1 Eden Space"} = 0
jvm_memory_used_bytes{id="G1 Survivor Space"} = 26000000  (24.8 MB)
jvm_memory_used_bytes{id="G1 Old Gen"} = 36000000  (34.4 MB)

Total used: ~60 MB
Max heap: 1024 MB
Utilization: 5.8%

GC Metrics:
- GC Count: 11 паuses
- Max Pause: 65 ms
- Avg Pause: 55 ms
- GC Overhead: 0.038%
```

### Рекомендации по Оптимизации

#### 1. Уменьшить Heap Size

**Рекомендация:**
```bash
# Было:
-Xms512m -Xmx1024m

# Стало:
-Xms256m -Xmx512m
```

**Обоснование:**
- Текущее использование: ~60 MB
- Запас: 512 MB дает ~8x overhead (достаточно)
- Экономия памяти: 512 MB на контейнер
- GC будет эффективнее на меньшем heap

**Применение:**
```dockerfile
# Dockerfile (ledger-service)
ENV JAVA_OPTS="\
  -Xms256m \
  -Xmx512m \
  -XX:+UseG1GC \
  -XX:MaxGCPauseMillis=200 \
  -XX:InitiatingHeapOccupancyPercent=45 \
  ..."
```

#### 2. Оставить G1GC (не менять!)

**Обоснование:**
- G1GC показывает отличные результаты:
  - Max pause: 65ms (цель была 200ms)
  - GC overhead: 0.038% (< 1% - отлично!)
  - Low promotion rate
- Подходит для heap 256MB - 4GB+
- Predictable pause times

**Настройки G1GC:**
```bash
-XX:+UseG1GC
-XX:MaxGCPauseMillis=200        # Target pause time
-XX:InitiatingHeapOccupancyPercent=45  # Когда начинать concurrent marking
-XX:G1ReservePercent=10          # Резерв для эвакуации
-XX:G1NewSizePercent=20          # Minimum young gen
-XX:G1MaxNewSizePercent=40       # Maximum young gen
```

#### 3. Мониторинг После Изменений

**Метрики для отслеживания:**
```promql
# Heap utilization (должен быть 20-70%)
(jvm_memory_used_bytes{area="heap"} / jvm_memory_max_bytes{area="heap"}) * 100

# GC pause (должен остаться < 100ms)
histogram_quantile(0.99, rate(jvm_gc_pause_seconds_bucket[5m])) * 1000

# GC overhead (должен остаться < 2%)
rate(jvm_gc_pause_seconds_sum[5m]) * 100

# Old Gen utilization (не должен быть > 80%)
jvm_memory_used_bytes{id="G1 Old Gen"} / jvm_memory_max_bytes{id="G1 Old Gen"} * 100
```

**Алерты:**
```yaml
- alert: HighHeapUtilization
  expr: (jvm_memory_used_bytes{area="heap"} / jvm_memory_max_bytes{area="heap"}) * 100 > 90
  annotations:
    summary: "Heap > 90% - возможно нужно увеличить -Xmx"

- alert: HighOldGenUtilization
  expr: (jvm_memory_used_bytes{id="G1 Old Gen"} / jvm_memory_max_bytes{id="G1 Old Gen"}) * 100 > 80
  annotations:
    summary: "Old Gen > 80% - риск Full GC"
```

---

## Оптимизация Connection Pool

### Текущие Настройки

```yaml
# application.yml
spring:
  datasource:
    hikari:
      maximum-pool-size: 10
      minimum-idle: 10
      connection-timeout: 30000
      idle-timeout: 600000
```

### Анализ Метрик

```promql
# Активные соединения (peak)
max_over_time(hikaricp_connections_active[1h])
# Результат: ~5 connections

# Utilization
(hikaricp_connections_active / hikaricp_connections) * 100
# Результат: ~50% peak

# Pending connections
hikaricp_connections_pending
# Результат: 0 (нет ожидающих)
```

### Рекомендации

**Формула для sizing:**
```
connections = (core_count * 2) + effective_spindle_count
```

Для типичного сервера:
- Core count: 4
- Spindle count (SSD): 1
- Рекомендуемый размер: 4 * 2 + 1 = 9-10 connections

**Рекомендация:**
```yaml
spring:
  datasource:
    hikari:
      maximum-pool-size: 20      # Увеличить для spike loads
      minimum-idle: 5            # Уменьшить для экономии ресурсов
      connection-timeout: 30000  # 30 seconds (оставить)
      idle-timeout: 600000       # 10 minutes (оставить)
      max-lifetime: 1800000      # 30 minutes (добавить)
      leak-detection-threshold: 60000  # 60 seconds (добавить)
```

**Обоснование:**
- `maximum-pool-size: 20` - запас для spike нагрузки
- `minimum-idle: 5` - экономия ресурсов в idle time
- `max-lifetime: 30m` - ротация connections (избежать stale connections)
- `leak-detection-threshold` - детект утечек connections

---

## LLM-Assisted Optimization

### Workflow

```
┌─────────────────┐
│ 1. Run Load Test│
└────────┬────────┘
         │
         ▼
┌─────────────────────┐
│ 2. Collect Metrics  │
│    ./collect-metrics.sh │
└────────┬────────────┘
         │
         ▼
┌──────────────────────────┐
│ 3. Send to LLM           │
│    (ChatGPT / Claude)    │
│    Paste metrics output  │
└────────┬─────────────────┘
         │
         ▼
┌──────────────────────────┐
│ 4. Analyze & Recommend   │
│    - Heap sizing         │
│    - GC tuning           │
│    - Connection pool     │
│    - Thread pool         │
└────────┬─────────────────┘
         │
         ▼
┌──────────────────────────┐
│ 5. Apply Changes         │
│    Edit Dockerfile       │
│    Edit application.yml  │
└────────┬─────────────────┘
         │
         ▼
┌──────────────────────────┐
│ 6. Rerun Tests           │
│    Compare metrics       │
└──────────────────────────┘
```

### Сбор Метрик для LLM

**Скрипт collect-metrics.sh:**
```bash
#!/bin/bash

echo "=== JVM Memory Metrics ==="
curl -s http://localhost:8082/actuator/metrics/jvm.memory.used | jq
curl -s http://localhost:8082/actuator/metrics/jvm.memory.max | jq

echo ""
echo "=== GC Metrics ==="
curl -s http://localhost:8082/actuator/metrics/jvm.gc.pause | jq
curl -s http://localhost:8082/actuator/metrics/jvm.gc.memory.allocated | jq

echo ""
echo "=== HikariCP Metrics ==="
curl -s http://localhost:8082/actuator/metrics/hikaricp.connections.active | jq
curl -s http://localhost:8082/actuator/metrics/hikaricp.connections | jq

echo ""
echo "=== Business Metrics ==="
curl -s http://localhost:8082/actuator/metrics/ledger.journal.entries.total | jq
curl -s http://localhost:8082/actuator/metrics/ledger.journal.write.time | jq

echo ""
echo "=== Load Test Summary ==="
cat load-tests/target/gatling/*/js/stats.json | jq '.stats.numberOfRequests'
```

**Использование:**
```bash
chmod +x collect-metrics.sh
./collect-metrics.sh > metrics-report.txt

# Отправить metrics-report.txt в ChatGPT/Claude
```

### Промпт для LLM

```
Я провел нагрузочное тестирование моей платежной платформы (Java Spring Boot).
Вот метрики:

[Вставить содержимое metrics-report.txt]

Пожалуйста проанализируй и предложи оптимизации для:
1. JVM heap size (сейчас -Xms512m -Xmx1024m)
2. Garbage Collector (сейчас G1GC)
3. HikariCP connection pool (сейчас max=10, min=10)
4. Thread pool settings
5. Другие узкие места

Результаты нагрузочного теста:
- Spike test: 2236 requests, 0 failures
- P99 latency: 2566ms
- Throughput: ~37 req/s
```

**Пример ответа LLM:**
```
Анализ метрик:

1. JVM Heap:
   - Использование: 60 MB / 1024 MB (5.8%)
   - Рекомендация: Уменьшить до -Xms256m -Xmx512m
   - Экономия: 512 MB памяти

2. GC:
   - Max pause: 65ms (отлично!)
   - Overhead: 0.038% (отлично!)
   - Рекомендация: Оставить G1GC без изменений

3. HikariCP:
   - Peak utilization: 50%
   - Рекомендация: max=20 (для spike), min=5 (экономия)

4. Bottleneck:
   - P99 latency 2566ms - проверить database queries
   - Добавить индексы на часто используемые поля
```

---

## Production Readiness

### Checklist

**JVM Configuration:**
- ✅ Heap size оптимизирован (256m-512m)
- ✅ G1GC с predictable pause times (< 100ms)
- ✅ JFR continuous recording (< 1% overhead)
- ✅ Heap dump при OOM (`-XX:+HeapDumpOnOutOfMemoryError`)
- ✅ GC logs включены (`-Xlog:gc*`)

**Monitoring:**
- ✅ Prometheus scraping каждые 15 секунд
- ✅ 15 критических алертов настроены
- ✅ Grafana dashboards (JVM + Business)
- ✅ Health checks для всех сервисов

**Connection Pool:**
- ✅ HikariCP max=20, min=5
- ✅ Leak detection enabled (60s threshold)
- ✅ Connection lifecycle management (30m max-lifetime)

**Resilience:**
- ✅ Circuit Breaker (Resilience4j)
- ✅ Rate Limiter (100 req/s)
- ✅ Bulkhead (50 concurrent)
- ✅ Retry with exponential backoff

**Database:**
- ✅ SERIALIZABLE isolation
- ✅ Connection pooling
- ✅ Индексы на часто используемые поля
- ✅ Gap-free offset generation

**Kafka:**
- ✅ `acks=all`
- ✅ `enable.idempotence=true`
- ✅ Manual offset commit
- ✅ Consumer lag < 1000 messages

### SLI/SLO Targets

**Service Level Indicators:**

| Metric | Target | Alert Threshold |
|--------|--------|-----------------|
| Availability | > 99.9% | < 99.5% |
| P99 Latency | < 2s | > 3s |
| Throughput | > 100 TPS | < 50 TPS |
| Error Rate | < 0.1% | > 0.5% |
| Heap Usage | 20-70% | > 90% |
| GC Pause | < 100ms | > 200ms |
| Consumer Lag | < 100 | > 1000 |
| Connection Pool | < 80% | > 90% |

---

## Заключение

### Что У Нас Есть

**Метрики:**
- ✅ JVM (heap, GC, threads, CPU)
- ✅ Business (transactions, latency, idempotency)
- ✅ HTTP (requests, errors, latency)
- ✅ Kafka (lag, throughput)
- ✅ Database (connection pool)
- ✅ Resilience (circuit breaker, rate limiter)

**Инструменты:**
- ✅ Prometheus (time-series database)
- ✅ Grafana (visualization)
- ✅ JFR (continuous profiling)
- ✅ JMC (JFR analysis)
- ✅ Eclipse MAT (heap dump analysis)

**Оптимизации:**
- ✅ Heap: 512m → экономия ресурсов
- ✅ G1GC: отличная производительность
- ✅ HikariCP: max=20 для spike loads
- ✅ Alerting: 15 критических алертов

### Следующие Шаги

1. **Применить оптимизации** из этого раздела
2. **Запустить load tests** и сравнить метрики
3. **Настроить alerting** (Alertmanager + Slack/PagerDuty)
4. **Создать Grafana dashboards** для бизнес метрик
5. **Continuous profiling** с автоматическим анализом JFR

---

**[← Предыдущая: Тестирование](./04_TESTING_GUIDE.md) | [Следующая: Troubleshooting →](./06_TROUBLESHOOTING.md)**

**[↑ Вернуться к оглавлению](./COMPLETE_GUIDE_INDEX.md)**
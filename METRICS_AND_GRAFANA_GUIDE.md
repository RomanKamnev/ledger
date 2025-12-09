# Руководство по Метрикам и Grafana Мониторингу

## Обзор

Платформа полностью интегрирована с Prometheus и Grafana для мониторинга всех компонентов системы. Это руководство описывает доступные метрики, их назначение и как их визуализировать в Grafana.

---

## Архитектура Мониторинга

```
┌──────────────────────┐
│  Spring Boot Apps    │
│  - Payments API      │
│  - Ledger Service    │──► Expose /actuator/prometheus
│  - Balance Projection│
└──────────────────────┘
           │
           │ HTTP Scrape (15s interval)
           ▼
    ┌──────────────┐
    │  Prometheus  │──► Store time-series data
    │  Port 9090   │
    └──────────────┘
           │
           │ PromQL queries
           ▼
    ┌──────────────┐
    │   Grafana    │──► Visualize dashboards
    │   Port 3000  │
    └──────────────┘
```

---

## Конфигурация Prometheus

### Scrape Configuration

**Файл:** `monitoring/prometheus.yml`

```yaml
scrape_configs:
  - job_name: 'payments-api'
    metrics_path: '/actuator/prometheus'
    static_configs:
      - targets: ['payments-api:8081']

  - job_name: 'ledger-service'
    metrics_path: '/actuator/prometheus'
    static_configs:
      - targets: ['ledger-service:8082']

  - job_name: 'balance-projection'
    metrics_path: '/actuator/prometheus'
    static_configs:
      - targets: ['balance-projection:8084']
```

**Параметры:**
- **Scrape interval:** 15 seconds
- **Scrape timeout:** 10 seconds
- **Metrics path:** `/actuator/prometheus`

### Alert Rules

**Файл:** `monitoring/prometheus-alerts.yml`

Настроено **15 критических алертов** для:
- Kafka consumer lag
- Thread pool saturation
- Database connection pool exhaustion
- SERIALIZABLE conflicts
- Circuit breaker status
- Heap memory usage
- GC pause times
- Processing latency

---

## Доступные Метрики

### 1. JVM Метрики (Автоматические)

Эти метрики предоставляются Micrometer автоматически для всех сервисов.

#### Heap Memory

```promql
# Использованная heap память (bytes)
jvm_memory_used_bytes{area="heap", application="ledger-service"}

# Максимальная heap память (bytes)
jvm_memory_max_bytes{area="heap", application="ledger-service"}

# Committed heap память (bytes)
jvm_memory_committed_bytes{area="heap", application="ledger-service"}

# Процент использования heap
(jvm_memory_used_bytes{area="heap"} / jvm_memory_max_bytes{area="heap"}) * 100
```

**Что показывает:**
- Сколько heap памяти используется
- Есть ли риск OutOfMemoryError
- Насколько эффективно настроен heap size

**Grafana Panel:**
```json
{
  "title": "Heap Memory Usage",
  "targets": [
    {
      "expr": "jvm_memory_used_bytes{area=\"heap\",application=\"ledger-service\"} / 1024 / 1024"
    }
  ],
  "yaxis": {
    "label": "MB"
  }
}
```

---

#### Non-Heap Memory

```promql
# Metaspace, Code Cache, etc.
jvm_memory_used_bytes{area="nonheap", application="ledger-service"}
```

**Что показывает:**
- Metaspace (загруженные классы)
- Code Cache (compiled code)

---

#### Garbage Collection

```promql
# Количество GC событий
rate(jvm_gc_pause_seconds_count{application="ledger-service"}[5m])

# Средняя длительность GC паузы
rate(jvm_gc_pause_seconds_sum{application="ledger-service"}[5m]) /
rate(jvm_gc_pause_seconds_count{application="ledger-service"}[5m])

# P99 GC pause time
histogram_quantile(0.99,
  rate(jvm_gc_pause_seconds_bucket{application="ledger-service"}[5m]))

# Общее время в GC
rate(jvm_gc_pause_seconds_sum{application="ledger-service"}[5m]) * 100

# Memory allocated
rate(jvm_gc_memory_allocated_bytes_total{application="ledger-service"}[5m])

# Memory promoted to Old Gen
rate(jvm_gc_memory_promoted_bytes_total{application="ledger-service"}[5m])
```

**Что показывает:**
- Частота GC событий
- Длительность GC пауз (влияет на latency)
- Процент времени в GC (должен быть < 5%)
- Allocation rate (сколько памяти аллоцируется)
- Promotion rate (как быстро объекты попадают в Old Gen)

**Алерты:**
```yaml
- alert: HighGCPauseTime
  expr: rate(jvm_gc_pause_seconds_sum[5m]) / rate(jvm_gc_pause_seconds_count[5m]) > 0.1
  annotations:
    summary: "Средняя GC пауза > 100ms"
```

---

#### Threads

```promql
# Живые потоки
jvm_threads_live_threads{application="ledger-service"}

# Daemon потоки
jvm_threads_daemon_threads{application="ledger-service"}

# Пиковое количество потоков
jvm_threads_peak_threads{application="ledger-service"}

# Состояния потоков
jvm_threads_states_threads{state="runnable", application="ledger-service"}
jvm_threads_states_threads{state="blocked", application="ledger-service"}
jvm_threads_states_threads{state="waiting", application="ledger-service"}
```

**Что показывает:**
- Количество активных потоков
- Блокировки (blocked threads)
- Ожидания (waiting threads)
- Thread leaks

---

#### CPU

```promql
# CPU использование процессом
process_cpu_usage{application="ledger-service"}

# CPU использование системой
system_cpu_usage{application="ledger-service"}

# CPU count
system_cpu_count{application="ledger-service"}
```

---

#### Classes

```promql
# Загруженные классы
jvm_classes_loaded_classes{application="ledger-service"}

# Выгруженные классы
jvm_classes_unloaded_classes_total{application="ledger-service"}
```

---

### 2. Бизнес Метрики (Кастомные)

#### Ledger Service Metrics

**Journal Entries:**
```promql
# Общее количество записей в журнале
ledger_journal_entries_total{application="ledger-service"}

# Скорость записи (entries per second)
rate(ledger_journal_entries_total{application="ledger-service"}[1m])

# Transactions per second (делим на 2, т.к. DEBIT + CREDIT)
rate(ledger_journal_entries_total{application="ledger-service"}[1m]) / 2
```

**Что показывает:**
- Пропускная способность системы
- Нагрузка на ledger service

---

**Idempotency Hits:**
```promql
# Повторные запросы (дубликаты)
ledger_idempotency_hits_total{application="ledger-service"}

# Rate of duplicate requests
rate(ledger_idempotency_hits_total{application="ledger-service"}[5m])

# Процент дубликатов
(rate(ledger_idempotency_hits_total[5m]) /
 rate(ledger_journal_entries_total[5m])) * 100
```

**Что показывает:**
- Эффективность idempotency механизма
- Количество retry от клиентов

---

**Retries:**
```promql
# SERIALIZABLE конфликты с retry
ledger_retries_total{reason="serialization_conflict", application="ledger-service"}

# Retry rate per minute
rate(ledger_retries_total{application="ledger-service"}[5m]) * 60
```

**Что показывает:**
- Частота конфликтов SERIALIZABLE изоляции
- Нужно ли уменьшить concurrency

**Алерт:**
```yaml
- alert: HighSerializationConflictRate
  expr: rate(ledger_serialization_conflicts[5m]) * 60 > 10
  annotations:
    summary: "Более 10 конфликтов в минуту"
```

---

**Write Latency:**
```promql
# P50 latency
histogram_quantile(0.50,
  rate(ledger_journal_write_time_bucket{application="ledger-service"}[5m]))

# P95 latency
histogram_quantile(0.95,
  rate(ledger_journal_write_time_bucket{application="ledger-service"}[5m]))

# P99 latency
histogram_quantile(0.99,
  rate(ledger_journal_write_time_bucket{application="ledger-service"}[5m]))

# Max latency
ledger_journal_write_time_max{application="ledger-service"}

# Average latency
rate(ledger_journal_write_time_sum{application="ledger-service"}[5m]) /
rate(ledger_journal_write_time_count{application="ledger-service"}[5m])
```

**Что показывает:**
- Распределение времени записи в журнал
- Медленные запросы (outliers)
- Degradation в latency

**SLO Buckets:**
```yaml
# Настроено в application.yml
distribution:
  slo:
    http.server.requests: 10ms,50ms,100ms,200ms,500ms,1s,2s
```

**Алерт:**
```yaml
- alert: HighJournalWriteLatency
  expr: histogram_quantile(0.99, rate(ledger_journal_write_time_bucket[5m])) > 2
  annotations:
    summary: "P99 latency > 2 секунд"
```

---

#### Balance Projection Metrics

```promql
# Обновления балансов
balance_updates_total{application="balance-projection"}

# Rate of updates
rate(balance_updates_total{application="balance-projection"}[1m])

# CDC lag (если есть кастомная метрика)
balance_cdc_lag_seconds{application="balance-projection"}
```

---

#### SAGA Metrics

```promql
# Компенсационные транзакции
saga_compensations_total{application="ledger-service"}

# Rate of compensations
rate(saga_compensations_total{application="ledger-service"}[5m])

# SAGA state transitions
saga_state_transitions{state="COMPENSATED", application="ledger-service"}
```

**Что показывает:**
- Частота откатов транзакций
- Проблемы с валидацией
- Business logic errors

---

### 3. HTTP Метрики

```promql
# Requests per second
rate(http_server_requests_seconds_count{
  uri="/api/v1/payments/transfer",
  application="payments-api"
}[1m])

# P95 latency по endpoint
histogram_quantile(0.95,
  rate(http_server_requests_seconds_bucket{
    uri="/api/v1/payments/transfer",
    application="payments-api"
  }[5m]))

# Error rate (4xx, 5xx)
rate(http_server_requests_seconds_count{
  status=~"4..|5..",
  application="payments-api"
}[5m])

# Success rate
rate(http_server_requests_seconds_count{
  status=~"2..",
  application="payments-api"
}[5m]) /
rate(http_server_requests_seconds_count{
  application="payments-api"
}[5m]) * 100
```

**Метрики по статусам:**
```promql
# 2xx (успешные)
http_server_requests_seconds_count{status=~"2..", uri="/api/v1/payments/transfer"}

# 4xx (client errors)
http_server_requests_seconds_count{status=~"4..", uri="/api/v1/payments/transfer"}

# 5xx (server errors)
http_server_requests_seconds_count{status=~"5..", uri="/api/v1/payments/transfer"}
```

---

### 4. Kafka Метрики

#### Consumer Metrics

```promql
# Consumer lag (max across partitions)
kafka_consumer_fetch_manager_records_lag_max{
  job="ledger-service"
}

# Records consumed per second
rate(kafka_consumer_fetch_manager_records_consumed_total{
  job="ledger-service"
}[1m])

# Fetch latency
kafka_consumer_fetch_manager_fetch_latency_avg{
  job="ledger-service"
}

# Consumer coordinator metrics
kafka_consumer_coordinator_commit_latency_avg{
  job="ledger-service"
}
```

**Что показывает:**
- Отставание consumer от Kafka (lag)
- Скорость потребления сообщений
- Latency чтения из Kafka
- Проблемы с commit offset

**Алерты:**
```yaml
- alert: HighKafkaConsumerLag
  expr: kafka_consumer_fetch_manager_records_lag_max > 1000
  annotations:
    summary: "Consumer отстает на > 1000 сообщений"

- alert: ModerateKafkaConsumerLag
  expr: kafka_consumer_fetch_manager_records_lag_max > 500
```

---

#### Producer Metrics

```promql
# Records sent per second
rate(kafka_producer_metrics_record_send_total{
  job="payments-api"
}[1m])

# Request latency
kafka_producer_request_latency_avg{
  job="payments-api"
}

# Request rate
rate(kafka_producer_metrics_request_total{
  job="payments-api"
}[1m])

# Record error rate
rate(kafka_producer_metrics_record_error_total{
  job="payments-api"
}[5m])
```

---

### 5. Database Metrics (HikariCP)

```promql
# Active connections
hikaricp_connections_active{
  pool="HikariPool-1",
  application="ledger-service"
}

# Idle connections
hikaricp_connections_idle{
  pool="HikariPool-1",
  application="ledger-service"
}

# Pending threads (waiting for connection)
hikaricp_connections_pending{
  pool="HikariPool-1",
  application="ledger-service"
}

# Total connections
hikaricp_connections{
  pool="HikariPool-1",
  application="ledger-service"
}

# Pool utilization (%)
(hikaricp_connections_active{application="ledger-service"} /
 hikaricp_connections{application="ledger-service"}) * 100

# Connection acquisition time
hikaricp_connections_acquire_seconds{
  pool="HikariPool-1",
  application="ledger-service"
}

# Connection timeout count
hikaricp_connections_timeout_total{
  pool="HikariPool-1",
  application="ledger-service"
}
```

**Что показывает:**
- Загруженность connection pool
- Connection starvation
- Медленное получение соединений
- Timeout на соединения

**Алерты:**
```yaml
- alert: HighDatabaseConnectionUsage
  expr: hikaricp_connections_utilization > 90
  annotations:
    summary: "Connection pool загружен > 90%"
```

---

### 6. Resilience4j Metrics

#### Circuit Breaker

```promql
# Circuit breaker state (0=CLOSED, 1=OPEN, 2=HALF_OPEN)
resilience4j_circuitbreaker_state{
  name="kafka-producer",
  application="payments-api"
}

# Failure rate (%)
resilience4j_circuitbreaker_failure_rate{
  name="kafka-producer",
  application="payments-api"
}

# Slow call rate (%)
resilience4j_circuitbreaker_slow_call_rate{
  name="kafka-producer",
  application="payments-api"
}

# Successful calls
rate(resilience4j_circuitbreaker_calls_seconds_count{
  kind="successful",
  name="kafka-producer"
}[5m])

# Failed calls
rate(resilience4j_circuitbreaker_calls_seconds_count{
  kind="failed",
  name="kafka-producer"
}[5m])
```

**Алерт:**
```yaml
- alert: CircuitBreakerOpen
  expr: resilience4j_circuitbreaker_state{name="kafka-producer", state="open"} == 1
  annotations:
    summary: "Circuit breaker OPEN - Kafka недоступна"
```

---

#### Rate Limiter

```promql
# Available permissions
resilience4j_ratelimiter_available_permissions{
  name="payment-api",
  application="payments-api"
}

# Waiting threads
resilience4j_ratelimiter_waiting_threads{
  name="payment-api",
  application="payments-api"
}
```

**Что показывает:**
- Доступные разрешения (100 - used)
- Треды, ожидающие разрешение (backpressure)

---

#### Bulkhead

```promql
# Available concurrent calls
resilience4j_bulkhead_available_concurrent_calls{
  name="payment-operations",
  application="payments-api"
}

# Max allowed concurrent calls
resilience4j_bulkhead_max_allowed_concurrent_calls{
  name="payment-operations",
  application="payments-api"
}
```

---

### 7. Thread Pool Executor Metrics

```promql
# Active threads
executor_active_threads{
  name="kafka.consumer.executor",
  application="ledger-service"
}

# Pool size
executor_pool_size{
  name="kafka.consumer.executor",
  application="ledger-service"
}

# Queue size (backpressure indicator!)
executor_queued_tasks{
  name="kafka.consumer.executor",
  application="ledger-service"
}

# Completed tasks
rate(executor_completed_tasks_total{
  name="kafka.consumer.executor",
  application="ledger-service"
}[1m])
```

**Что показывает:**
- Загруженность thread pool
- Размер очереди (backpressure)
- Throughput обработки

**Алерты:**
```yaml
- alert: ThreadPoolQueueNearlyFull
  expr: executor_queued_tasks{name="kafka.consumer.executor"} > 40
  annotations:
    summary: "Очередь почти полна (40/50)"

- alert: ThreadPoolQueueFull
  expr: executor_queued_tasks{name="kafka.consumer.executor"} >= 50
  annotations:
    summary: "Очередь ПОЛНА - CallerRunsPolicy активен"
```

---

## Создание Grafana Dashboards

### Доступ к Grafana

```
URL: http://localhost:3000
Login: admin
Password: admin
```

### Автоматическая Datasource

Prometheus datasource уже настроен через provisioning:

**Файл:** `monitoring/grafana-datasources.yml`
```yaml
apiVersion: 1
datasources:
  - name: Prometheus
    type: prometheus
    url: http://prometheus:9090
    isDefault: true
```

---

### Dashboard 1: JVM Overview

**Create Dashboard:**
1. Grafana → Dashboards → New Dashboard
2. Add Panel

**Panels:**

**Panel 1: Heap Memory Usage**
```json
{
  "title": "Heap Memory Usage (MB)",
  "targets": [
    {
      "expr": "jvm_memory_used_bytes{area=\"heap\",application=\"ledger-service\"} / 1024 / 1024",
      "legendFormat": "Used"
    },
    {
      "expr": "jvm_memory_max_bytes{area=\"heap\",application=\"ledger-service\"} / 1024 / 1024",
      "legendFormat": "Max"
    }
  ],
  "yaxis": {
    "label": "Memory (MB)"
  }
}
```

**Panel 2: GC Pause Times**
```promql
histogram_quantile(0.99,
  rate(jvm_gc_pause_seconds_bucket{application="ledger-service"}[5m])) * 1000
```
Axis: milliseconds

**Panel 3: Thread Count**
```promql
jvm_threads_live_threads{application="ledger-service"}
```

**Panel 4: CPU Usage**
```promql
process_cpu_usage{application="ledger-service"} * 100
```
Axis: percent

---

### Dashboard 2: Business Metrics

**Panel 1: Transactions Per Second**
```promql
rate(ledger_journal_entries_total{application="ledger-service"}[1m]) / 2
```

**Panel 2: Write Latency Percentiles**
```promql
# P50
histogram_quantile(0.50, rate(ledger_journal_write_time_bucket[5m])) * 1000

# P95
histogram_quantile(0.95, rate(ledger_journal_write_time_bucket[5m])) * 1000

# P99
histogram_quantile(0.99, rate(ledger_journal_write_time_bucket[5m])) * 1000
```

**Panel 3: Idempotency Hit Rate**
```promql
rate(ledger_idempotency_hits_total{application="ledger-service"}[5m]) * 60
```

**Panel 4: Serialization Conflicts**
```promql
rate(ledger_retries_total{reason="serialization_conflict"}[5m]) * 60
```

---

### Dashboard 3: Kafka Monitoring

**Panel 1: Consumer Lag**
```promql
kafka_consumer_fetch_manager_records_lag_max{job="ledger-service"}
```

**Panel 2: Records Consumed/sec**
```promql
rate(kafka_consumer_fetch_manager_records_consumed_total{job="ledger-service"}[1m])
```

**Panel 3: Producer Records Sent/sec**
```promql
rate(kafka_producer_metrics_record_send_total{job="payments-api"}[1m])
```

---

### Dashboard 4: Database & Thread Pool

**Panel 1: Connection Pool Utilization**
```promql
(hikaricp_connections_active{application="ledger-service"} /
 hikaricp_connections{application="ledger-service"}) * 100
```

**Panel 2: Thread Pool Queue Depth**
```promql
executor_queued_tasks{name="kafka.consumer.executor",application="ledger-service"}
```
Thresholds:
- Green: 0-20
- Yellow: 21-40
- Red: 41-50

**Panel 3: Active Threads**
```promql
executor_active_threads{name="kafka.consumer.executor",application="ledger-service"}
```

---

### Dashboard 5: Resilience Patterns

**Panel 1: Circuit Breaker State**
```promql
resilience4j_circuitbreaker_state{name="kafka-producer"}
```
Value mappings:
- 0 → CLOSED (green)
- 1 → OPEN (red)
- 2 → HALF_OPEN (yellow)

**Panel 2: Rate Limiter Available Permits**
```promql
resilience4j_ratelimiter_available_permissions{name="payment-api"}
```

**Panel 3: Circuit Breaker Failure Rate**
```promql
resilience4j_circuitbreaker_failure_rate{name="kafka-producer"}
```

---

### Импорт Готового JVM Dashboard

```
1. Dashboards → Import
2. Import via grafana.com
3. Dashboard ID: 4701 (JVM Micrometer)
4. Select Prometheus datasource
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

## Проверка Метрик

### 1. Через Prometheus UI

```bash
# Открыть Prometheus
open http://localhost:9090

# Проверить targets
Status → Targets
# Все должны быть UP

# Проверить метрики
Graph → Expression
# Ввести: ledger_journal_entries_total
# Execute
```

### 2. Через Actuator Endpoint

```bash
# Все метрики в Prometheus формате
curl http://localhost:8082/actuator/prometheus

# Вывод:
# ledger_journal_entries_total 12345.0
# ledger_idempotency_hits_total 123.0
# jvm_memory_used_bytes{area="heap"} 524288000.0
# ...

# Все доступные метрики (JSON)
curl http://localhost:8082/actuator/metrics | jq

# Конкретная метрика
curl http://localhost:8082/actuator/metrics/ledger.journal.entries.total | jq
```

### 3. Через Health Endpoint

```bash
# Health check
curl http://localhost:8082/actuator/health | jq

# Вывод:
# {
#   "status": "UP",
#   "components": {
#     "db": {"status": "UP"},
#     "diskSpace": {"status": "UP"},
#     "kafka": {"status": "UP"},
#     "ping": {"status": "UP"}
#   }
# }
```

---

## Практические Примеры PromQL Queries

### Вычисление RED Metrics

**Rate (throughput):**
```promql
rate(http_server_requests_seconds_count{uri="/api/v1/payments/transfer"}[5m])
```

**Errors (error rate):**
```promql
rate(http_server_requests_seconds_count{uri="/api/v1/payments/transfer",status=~"5.."}[5m]) /
rate(http_server_requests_seconds_count{uri="/api/v1/payments/transfer"}[5m]) * 100
```

**Duration (latency):**
```promql
histogram_quantile(0.95,
  rate(http_server_requests_seconds_bucket{uri="/api/v1/payments/transfer"}[5m]))
```

---

### Вычисление USE Metrics (для системных ресурсов)

**Utilization (загруженность):**
```promql
# CPU
process_cpu_usage * 100

# Memory
(jvm_memory_used_bytes{area="heap"} / jvm_memory_max_bytes{area="heap"}) * 100

# Connection Pool
(hikaricp_connections_active / hikaricp_connections) * 100
```

**Saturation (насыщение):**
```promql
# Thread Pool Queue
executor_queued_tasks{name="kafka.consumer.executor"}

# Pending connections
hikaricp_connections_pending
```

**Errors:**
```promql
# Connection timeouts
rate(hikaricp_connections_timeout_total[5m])

# Kafka producer errors
rate(kafka_producer_metrics_record_error_total[5m])
```

---

### Корреляционный Анализ

**Найти причину медленных запросов:**

1. **High latency:**
```promql
histogram_quantile(0.99, rate(ledger_journal_write_time_bucket[5m])) > 1
```

2. **Check DB connections:**
```promql
hikaricp_connections_utilization > 0.8
```

3. **Check GC:**
```promql
rate(jvm_gc_pause_seconds_count[5m]) > 1
```

4. **Check SERIALIZABLE conflicts:**
```promql
rate(ledger_retries_total[5m]) > 0.1
```

---

## Alerting Best Practices

### Alert Severity Levels

**CRITICAL:**
- Production impact
- Requires immediate action
- Examples: CircuitBreakerOpen, HighHeapMemory, ThreadPoolQueueFull

**WARNING:**
- Potential issues
- Monitor closely
- Examples: ModerateConsumerLag, ElevatedGCTime

**INFO:**
- Informational
- No action required
- Examples: DeploymentStarted, ConfigChanged

---

### Alert Annotations

```yaml
- alert: HighSerializationConflictRate
  expr: rate(ledger_serialization_conflicts[5m]) * 60 > 10
  for: 5m
  labels:
    severity: warning
    component: database
  annotations:
    summary: "High SERIALIZABLE isolation conflict rate"
    description: "Conflicts at {{ $value }}/min. Consider reducing thread pool concurrency."
    dashboard: "http://grafana:3000/d/ledger-service"
    runbook: "https://wiki.company.com/runbooks/serialization-conflicts"
```

---

## Экспорт и Импорт Dashboards

### Экспорт Dashboard

```bash
# Через UI
Grafana → Dashboard → Settings → JSON Model → Copy to clipboard

# Через API
curl -H "Authorization: Bearer <api-key>" \
  http://localhost:3000/api/dashboards/uid/<dashboard-uid> | jq > dashboard.json
```

### Импорт Dashboard

```bash
# Через UI
Grafana → Dashboards → Import → Upload JSON file

# Через API
curl -X POST -H "Content-Type: application/json" \
  -H "Authorization: Bearer <api-key>" \
  -d @dashboard.json \
  http://localhost:3000/api/dashboards/db
```

---

## Заключение

### Что У Нас Есть

**Метрики:**
- ✅ JVM метрики (heap, GC, threads, CPU)
- ✅ Бизнес метрики (transactions, latency, idempotency)
- ✅ HTTP метрики (requests, errors, latency)
- ✅ Kafka метрики (lag, throughput, latency)
- ✅ Database метрики (connection pool, latency)
- ✅ Resilience метрики (circuit breaker, rate limiter)
- ✅ Thread pool метрики (queue, active threads)

**Инфраструктура:**
- ✅ Prometheus scraping (15s interval)
- ✅ 15 критических алертов
- ✅ Grafana datasource (auto-provisioned)
- ✅ Health checks для всех сервисов

**Профилирование:**
- ✅ JFR recording (continuous, low overhead)
- ✅ GC logs (для анализа)
- ✅ Heap dumps (при OOM)
- ✅ JMX endpoints (для JConsole/VisualVM)

### Основные Показатели для Мониторинга

**SLI (Service Level Indicators):**
1. **Availability:** `up{job="ledger-service"} == 1`
2. **Latency:** P99 < 2s для journal writes
3. **Throughput:** > 100 TPS
4. **Error Rate:** < 0.1%

**Health Signals:**
1. Heap < 90%
2. GC pause < 200ms
3. Consumer lag < 1000
4. Connection pool < 90%
5. Thread pool queue < 40

**Business KPIs:**
1. Transactions per second
2. Idempotency hit rate
3. SAGA compensation rate
4. Balance projection lag

---

### Следующие Шаги

1. **Создать dashboards** в Grafana
2. **Настроить alerting** (Alertmanager)
3. **Интегрировать с Slack/PagerDuty**
4. **Настроить log aggregation** (ELK/Loki)
5. **Distributed tracing** (Jaeger/Zipkin)

---

*Документ создан: 2025-12-09*
*Версия: 1.0*
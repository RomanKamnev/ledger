# 🔧 Часть 6: Troubleshooting и FAQ

## Содержание
- [Частые Проблемы](#частые-проблемы)
- [Debugging Commands](#debugging-commands)
- [Логи и Диагностика](#логи-и-диагностика)
- [FAQ](#faq)
- [Kubectl Cheat Sheet](#kubectl-cheat-sheet)
- [Полезные Скрипты](#полезные-скрипты)

---

## Частые Проблемы

### 1. Kafka Не Запускается

**Симптомы:**
```bash
kubectl get pods -n ledger-platform
# NAME                          READY   STATUS             RESTARTS
# kafka-0                       0/1     CrashLoopBackOff   5
```

**Причины и решения:**

**A. Недостаточно памяти**
```bash
# Проверить логи
kubectl logs kafka-0 -n ledger-platform

# Вывод:
# OutOfMemoryError: Java heap space

# Решение: Увеличить heap в values.yaml
# kafka:
#   heapOpts: "-Xms512m -Xmx1024m"  # было 256m/512m
```

**B. Порт уже занят**
```bash
# Проверить порты
kubectl get svc -n ledger-platform | grep kafka

# Решение: Изменить порт или удалить конфликтующий сервис
```

**C. PVC не может быть bound**
```bash
# Проверить PVC
kubectl get pvc -n ledger-platform

# NAME              STATUS    VOLUME
# kafka-data-kafka-0  Pending

# Решение: Проверить StorageClass
kubectl get storageclass
# Убедиться что есть default StorageClass
```

---

### 2. PostgreSQL Недоступна

**Симптомы:**
```bash
curl http://localhost:8082/actuator/health | jq
# {
#   "status": "DOWN",
#   "components": {
#     "db": {
#       "status": "DOWN",
#       "details": {
#         "error": "org.postgresql.util.PSQLException: Connection refused"
#       }
#     }
#   }
# }
```

**Причины и решения:**

**A. PostgreSQL pod не запущен**
```bash
# Проверить pods
kubectl get pods -n ledger-platform | grep postgres

# Решение: Запустить PostgreSQL
kubectl apply -f k8s/postgres/
```

**B. Неправильные credentials**
```bash
# Проверить секрет
kubectl get secret postgres-secret -n ledger-platform -o yaml

# Проверить что POSTGRES_USER/PASSWORD совпадают в:
# 1. Secret
# 2. application.yml (datasource.username/password)

# Решение: Обновить credentials
kubectl edit secret postgres-secret -n ledger-platform
```

**C. Database не создана**
```bash
# Подключиться к PostgreSQL
kubectl exec -it postgres-0 -n ledger-platform -- psql -U ledger

# Проверить базы данных
\l

# Если базы нет - создать
CREATE DATABASE ledger;

# Выйти
\q
```

**D. Network policy блокирует доступ**
```bash
# Проверить network policies
kubectl get networkpolicies -n ledger-platform

# Временно удалить для диагностики
kubectl delete networkpolicy <name> -n ledger-platform
```

---

### 3. Circuit Breaker Открыт

**Симптомы:**
```bash
# API возвращает 503 Service Unavailable
curl -X POST http://localhost:8081/api/v1/payments/transfer \
  -H "Content-Type: application/json" \
  -d '{"idempotency_key": "test", ...}'

# HTTP/1.1 503 Service Unavailable
# {"error": "Circuit breaker is OPEN"}
```

**Диагностика:**
```bash
# Проверить состояние circuit breaker
curl http://localhost:8081/actuator/circuitbreakers | jq

# Вывод:
# {
#   "circuitBreakers": {
#     "kafka-producer": {
#       "state": "OPEN",
#       "failureRate": "75.5%",
#       "slowCallRate": "0%"
#     }
#   }
# }
```

**Причины и решения:**

**A. Kafka недоступна**
```bash
# Проверить Kafka
kubectl get pods -n ledger-platform | grep kafka

# Проверить логи
kubectl logs kafka-0 -n ledger-platform --tail=50

# Решение: Перезапустить Kafka
kubectl delete pod kafka-0 -n ledger-platform
# Подождать автоматического перезапуска
```

**B. Слишком много ошибок**
```bash
# Circuit breaker откроется если:
# - Failure rate > 50% (за последние 100 запросов)
# - Slow call rate > 50% (вызовы > 60s)

# Решение: Подождать recovery
# Circuit breaker автоматически перейдет в HALF_OPEN через 60 секунд
# Если тестовые запросы успешны - вернется в CLOSED

# Проверить через 60 секунд
curl http://localhost:8081/actuator/circuitbreakers | jq '.circuitBreakers."kafka-producer".state'
# "HALF_OPEN" -> "CLOSED"
```

**C. Принудительный reset (НЕ рекомендуется для production)**
```bash
# Перезапустить payments-api
kubectl delete pod -l app=payments-api -n ledger-platform

# Circuit breaker сбросится в CLOSED
```

---

### 4. Высокий Consumer Lag

**Симптомы:**
```bash
# Prometheus метрика
kafka_consumer_fetch_manager_records_lag_max > 1000
```

**Диагностика:**
```bash
# Проверить lag
kubectl exec -it kafka-0 -n ledger-platform -- kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group ledger-service-group

# Вывод:
# GROUP                  TOPIC              PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
# ledger-service-group   payments.transfer  0          12345           15000           2655
```

**Причины и решения:**

**A. Consumer медленно обрабатывает сообщения**
```bash
# Проверить CPU/Memory utilization
kubectl top pods -n ledger-platform

# Решение: Увеличить ресурсы
kubectl edit deployment ledger-service -n ledger-platform
# resources:
#   limits:
#     memory: "2Gi"  # было 1Gi
#     cpu: "2"       # было 1
```

**B. SERIALIZABLE конфликты**
```bash
# Проверить метрику
curl http://localhost:8082/actuator/metrics/ledger.retries.total | jq

# Если много конфликтов - уменьшить concurrency
# application.yml:
# kafka:
#   consumer:
#     concurrency: 5  # было 10
```

**C. Длинные транзакции**
```bash
# Проверить active queries
kubectl exec -it postgres-0 -n ledger-platform -- psql -U ledger -c \
  "SELECT pid, now() - pg_stat_activity.query_start AS duration, query
   FROM pg_stat_activity
   WHERE state = 'active'
   ORDER BY duration DESC;"

# Если есть долгие запросы - оптимизировать
# Добавить индексы, проверить N+1 queries
```

---

### 5. OutOfMemoryError: Java Heap Space

**Симптомы:**
```bash
# Pod постоянно перезапускается
kubectl get pods -n ledger-platform

# NAME                           READY   STATUS    RESTARTS
# ledger-service-7d8f9c5b-xyz    0/1     OOMKilled 5

# Логи
kubectl logs ledger-service-7d8f9c5b-xyz -n ledger-platform --previous

# java.lang.OutOfMemoryError: Java heap space
```

**Диагностика:**
```bash
# Проверить heap dump (если включен HeapDumpOnOutOfMemoryError)
kubectl exec -it ledger-service-7d8f9c5b-xyz -n ledger-platform -- ls -lh /app/heapdumps/

# Скопировать heap dump
kubectl cp ledger-platform/ledger-service-7d8f9c5b-xyz:/app/heapdumps/heap.hprof ./heap.hprof

# Анализировать в Eclipse MAT
```

**Решения:**

**A. Увеличить heap**
```bash
# Dockerfile или deployment.yaml
env:
  - name: JAVA_OPTS
    value: "-Xms512m -Xmx1024m"  # было -Xms256m -Xmx512m
```

**B. Memory leak**
```bash
# Анализировать heap dump в Eclipse MAT
# Искать:
# 1. Leak Suspects Report
# 2. Dominator Tree - кто держит большие объекты
# 3. Histogram - классы с максимальным Retained Heap

# Типичные утечки:
# - Незакрытые InputStream/OutputStream
# - Collections без bounds (HashMap, ArrayList растут бесконечно)
# - ThreadLocal не очищается
# - Listeners не удаляются
```

**C. Недостаточно container memory limit**
```bash
# Heap + Non-Heap + Off-Heap должны помещаться в container limit

# Правило:
# Container Memory Limit >= Heap + (Heap * 0.5)

# Пример:
# Heap: 512MB
# Container limit: 512MB + 256MB = 768MB минимум

# Обновить deployment
kubectl edit deployment ledger-service -n ledger-platform

# resources:
#   limits:
#     memory: "1Gi"  # было 512Mi
```

---

### 6. SERIALIZABLE Isolation Conflicts

**Симптомы:**
```bash
# Логи
# WARN: SERIALIZABLE conflict detected - retrying
# ERROR: could not serialize access due to concurrent update

# Метрики
curl http://localhost:8082/actuator/metrics/ledger.retries.total | jq
# { "count": 1234 }  # Слишком много!
```

**Диагностика:**
```bash
# Проверить concurrent transactions
kubectl exec -it postgres-0 -n ledger-platform -- psql -U ledger -c \
  "SELECT count(*) FROM pg_stat_activity WHERE state = 'active' AND query LIKE '%ledger_journal%';"

# Вывод: 15 active transactions (много!)
```

**Решения:**

**A. Уменьшить concurrency**
```yaml
# application.yml
kafka:
  consumer:
    concurrency: 5  # было 10
```

**B. Уменьшить thread pool**
```yaml
# application.yml
spring:
  task:
    execution:
      pool:
        max-size: 10  # было 20
```

**C. Увеличить retry backoff**
```java
@Retryable(
    value = SerializationConflictException.class,
    maxAttempts = 5,        // было 3
    backoff = @Backoff(
        delay = 200,         // было 100
        multiplier = 3       // было 2
    )
)
```

**D. Альтернатива: READ COMMITTED (НЕ рекомендуется)**
```yaml
# application.yml (только если SERIALIZABLE невозможен)
spring:
  datasource:
    hikari:
      transaction-isolation: TRANSACTION_READ_COMMITTED
# ВНИМАНИЕ: Потеряете строгие гарантии консистентности!
```

---

## Debugging Commands

### Kubernetes

**Pods:**
```bash
# Список всех pods
kubectl get pods -n ledger-platform

# Detailed pod info
kubectl describe pod <pod-name> -n ledger-platform

# Логи
kubectl logs <pod-name> -n ledger-platform --tail=100 -f

# Логи предыдущего контейнера (если pod перезапускался)
kubectl logs <pod-name> -n ledger-platform --previous

# Exec в контейнер
kubectl exec -it <pod-name> -n ledger-platform -- /bin/bash

# Port forward
kubectl port-forward <pod-name> 8080:8080 -n ledger-platform
```

**Services:**
```bash
# Список services
kubectl get svc -n ledger-platform

# Describe service
kubectl describe svc <service-name> -n ledger-platform

# Endpoints
kubectl get endpoints -n ledger-platform
```

**Deployments:**
```bash
# Список deployments
kubectl get deployments -n ledger-platform

# Статус rollout
kubectl rollout status deployment/<deployment-name> -n ledger-platform

# История rollout
kubectl rollout history deployment/<deployment-name> -n ledger-platform

# Откат к предыдущей версии
kubectl rollout undo deployment/<deployment-name> -n ledger-platform
```

**Resources:**
```bash
# CPU и Memory usage
kubectl top pods -n ledger-platform
kubectl top nodes

# Resource limits
kubectl describe pod <pod-name> -n ledger-platform | grep -A 5 "Limits:"
```

---

### PostgreSQL

**Подключение:**
```bash
# Exec в postgres pod
kubectl exec -it postgres-0 -n ledger-platform -- psql -U ledger

# Или с хоста (если есть port-forward)
psql -h localhost -p 5432 -U ledger -d ledger
```

**Полезные команды:**
```sql
-- Список баз данных
\l

-- Подключиться к базе
\c ledger

-- Список таблиц
\dt

-- Описание таблицы
\d ledger_journal

-- Размер таблицы
SELECT pg_size_pretty(pg_total_relation_size('ledger_journal'));

-- Количество записей
SELECT count(*) FROM ledger_journal;

-- Active queries
SELECT pid, now() - pg_stat_activity.query_start AS duration, query
FROM pg_stat_activity
WHERE state = 'active'
ORDER BY duration DESC;

-- Locks
SELECT * FROM pg_locks WHERE NOT granted;

-- Kill slow query
SELECT pg_terminate_backend(12345);  -- PID from pg_stat_activity

-- Vacuum stats
SELECT schemaname, tablename, last_vacuum, last_autovacuum
FROM pg_stat_user_tables
WHERE schemaname = 'public';

-- Index usage
SELECT schemaname, tablename, indexname, idx_scan
FROM pg_stat_user_indexes
WHERE schemaname = 'public'
ORDER BY idx_scan;

-- Cache hit ratio (должен быть > 99%)
SELECT
  sum(heap_blks_read) as heap_read,
  sum(heap_blks_hit) as heap_hit,
  sum(heap_blks_hit) / (sum(heap_blks_hit) + sum(heap_blks_read)) as ratio
FROM pg_statio_user_tables;
```

---

### Kafka

**Exec в Kafka pod:**
```bash
kubectl exec -it kafka-0 -n ledger-platform -- bash
```

**Topics:**
```bash
# Список topics
kafka-topics.sh --bootstrap-server localhost:9092 --list

# Описание topic
kafka-topics.sh --bootstrap-server localhost:9092 \
  --describe --topic payments.transfer.command

# Создать topic
kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic test-topic --partitions 3 --replication-factor 1

# Удалить topic
kafka-topics.sh --bootstrap-server localhost:9092 \
  --delete --topic test-topic
```

**Consumer Groups:**
```bash
# Список consumer groups
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list

# Описание group (lag, offsets)
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group ledger-service-group

# Reset offsets (ОПАСНО!)
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group ledger-service-group \
  --topic payments.transfer.command \
  --reset-offsets --to-earliest --execute
```

**Messages:**
```bash
# Читать сообщения с начала
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic payments.transfer.command \
  --from-beginning

# Читать сообщения с timestamp
kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic payments.transfer.command \
  --from-beginning \
  --property print.timestamp=true

# Отправить тестовое сообщение
echo '{"test": "message"}' | kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic test-topic
```

---

### Prometheus

```bash
# Проверить targets
curl http://localhost:9090/api/v1/targets | jq

# Query метрики
curl -G http://localhost:9090/api/v1/query \
  --data-urlencode 'query=jvm_memory_used_bytes{area="heap"}' | jq

# Range query
curl -G http://localhost:9090/api/v1/query_range \
  --data-urlencode 'query=rate(http_server_requests_seconds_count[5m])' \
  --data-urlencode 'start=2025-12-10T10:00:00Z' \
  --data-urlencode 'end=2025-12-10T11:00:00Z' \
  --data-urlencode 'step=15s' | jq
```

---

## Логи и Диагностика

### Централизованные Логи

**Включение JSON logging:**
```yaml
# application.yml
logging:
  pattern:
    console: '{"timestamp":"%d{ISO8601}","level":"%p","thread":"%t","logger":"%c{1}","message":"%m","trace_id":"%X{trace_id}","span_id":"%X{span_id}"}%n'
```

**Фильтрация логов:**
```bash
# Только ошибки
kubectl logs <pod-name> -n ledger-platform | grep '"level":"ERROR"'

# По trace_id
kubectl logs <pod-name> -n ledger-platform | grep '"trace_id":"abc-123"'

# По logger
kubectl logs <pod-name> -n ledger-platform | grep '"logger":"LedgerService"'

# Подсчет ошибок
kubectl logs <pod-name> -n ledger-platform --since=1h | grep -c '"level":"ERROR"'
```

### Log Levels

**Изменить log level без перезапуска:**
```bash
# Проверить текущий level
curl http://localhost:8082/actuator/loggers/com.ledger.service | jq

# Изменить на DEBUG
curl -X POST http://localhost:8082/actuator/loggers/com.ledger.service \
  -H "Content-Type: application/json" \
  -d '{"configuredLevel": "DEBUG"}'

# Вернуть обратно на INFO
curl -X POST http://localhost:8082/actuator/loggers/com.ledger.service \
  -H "Content-Type: application/json" \
  -d '{"configuredLevel": "INFO"}'
```

---

## FAQ

### Q1: Как узнать, почему pod не запускается?

**A:**
```bash
# 1. Проверить статус
kubectl describe pod <pod-name> -n ledger-platform

# Смотреть секции:
# - Events (последние события)
# - Conditions (почему pod не Ready)
# - Containers → State → Waiting → Reason

# 2. Проверить логи
kubectl logs <pod-name> -n ledger-platform

# 3. Если pod сразу падает
kubectl logs <pod-name> -n ledger-platform --previous
```

---

### Q2: Как проверить что Kafka работает?

**A:**
```bash
# 1. Pod запущен
kubectl get pods -n ledger-platform | grep kafka
# kafka-0   1/1   Running

# 2. Порты слушают
kubectl exec kafka-0 -n ledger-platform -- netstat -tulpn | grep 9092

# 3. Topics созданы
kubectl exec kafka-0 -n ledger-platform -- \
  kafka-topics.sh --bootstrap-server localhost:9092 --list

# 4. Отправить тестовое сообщение
echo "test" | kubectl exec -i kafka-0 -n ledger-platform -- \
  kafka-console-producer.sh --bootstrap-server localhost:9092 --topic test-topic

# 5. Прочитать
kubectl exec kafka-0 -n ledger-platform -- \
  kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic test-topic --from-beginning --max-messages 1
```

---

### Q3: Как сделать перевод в обход API (напрямую в Kafka)?

**A:**
```bash
# Отправить JSON в Kafka topic
kubectl exec -it kafka-0 -n ledger-platform -- bash

# Внутри контейнера
cat > /tmp/transfer.json << 'EOF'
{
  "transaction_id": "manual-test-001",
  "idempotency_key": "manual-001",
  "from_account": "ACC001",
  "to_account": "ACC002",
  "amount": 50.00,
  "currency": "USD",
  "description": "Manual test transfer",
  "timestamp": "2025-12-10T10:00:00Z"
}
EOF

cat /tmp/transfer.json | kafka-console-producer.sh \
  --bootstrap-server localhost:9092 \
  --topic payments.transfer.command
```

---

### Q4: Как очистить все данные и начать заново?

**A:**
```bash
# ВНИМАНИЕ: Удаляет ВСЕ данные!

# 1. Удалить namespace
kubectl delete namespace ledger-platform

# 2. Подождать удаления
kubectl get namespaces --watch

# 3. Удалить PVCs (если остались)
kubectl get pvc --all-namespaces | grep ledger
kubectl delete pvc <pvc-name> -n <namespace>

# 4. Заново задеплоить
./start.sh
```

---

### Q5: Как узнать текущий баланс счета?

**A:**
```bash
# Через API
curl http://localhost:8084/api/v1/balance/ACC001 | jq

# Напрямую из БД
kubectl exec -it postgres-0 -n ledger-platform -- psql -U ledger -c \
  "SELECT * FROM account_balances WHERE account_id = 'ACC001';"

# Вычислить из журнала (source of truth)
kubectl exec -it postgres-0 -n ledger-platform -- psql -U ledger -c \
  "SELECT
     account_id,
     SUM(CASE WHEN entry_type = 'CREDIT' THEN amount ELSE -amount END) as balance
   FROM ledger_journal
   WHERE account_id = 'ACC001'
   GROUP BY account_id;"
```

---

### Q6: Как найти все транзакции для счета?

**A:**
```sql
-- Подключиться к PostgreSQL
kubectl exec -it postgres-0 -n ledger-platform -- psql -U ledger

-- Все транзакции для ACC001
SELECT
  transaction_id,
  entry_type,
  amount,
  description,
  created_at
FROM ledger_journal
WHERE account_id = 'ACC001'
ORDER BY created_at DESC
LIMIT 10;

-- Транзакции между двумя счетами
SELECT
  j1.transaction_id,
  j1.account_id as from_account,
  j2.account_id as to_account,
  j1.amount,
  j1.description,
  j1.created_at
FROM ledger_journal j1
JOIN ledger_journal j2 ON j1.transaction_id = j2.transaction_id
WHERE j1.entry_type = 'DEBIT'
  AND j2.entry_type = 'CREDIT'
  AND (j1.account_id = 'ACC001' OR j2.account_id = 'ACC001')
ORDER BY j1.created_at DESC;
```

---

## Kubectl Cheat Sheet

### Быстрые Команды

```bash
# Alias для удобства
alias k=kubectl
alias kgp='kubectl get pods -n ledger-platform'
alias kl='kubectl logs -n ledger-platform'
alias kd='kubectl describe -n ledger-platform'

# Все ресурсы в namespace
kubectl get all -n ledger-platform

# Watch pods
kubectl get pods -n ledger-platform --watch

# Все события
kubectl get events -n ledger-platform --sort-by='.lastTimestamp'

# Рестарт deployment (recreate pods)
kubectl rollout restart deployment/<name> -n ledger-platform

# Масштабирование
kubectl scale deployment/<name> --replicas=3 -n ledger-platform

# Быстрый port-forward
kubectl port-forward svc/payments-api 8081:8081 -n ledger-platform &
kubectl port-forward svc/ledger-service 8082:8082 -n ledger-platform &
kubectl port-forward svc/balance-projection 8084:8084 -n ledger-platform &
kubectl port-forward svc/prometheus 9090:9090 -n ledger-platform &
kubectl port-forward svc/grafana 3000:3000 -n ledger-platform &
```

---

## Полезные Скрипты

### health-check.sh

```bash
#!/bin/bash

echo "=== Health Check ==="

services=(
  "http://localhost:8081/actuator/health|Payments API"
  "http://localhost:8082/actuator/health|Ledger Service"
  "http://localhost:8084/actuator/health|Balance Projection"
  "http://localhost:9090/-/healthy|Prometheus"
  "http://localhost:3000/api/health|Grafana"
)

for service in "${services[@]}"; do
  IFS='|' read -r url name <<< "$service"

  status=$(curl -s -o /dev/null -w "%{http_code}" "$url")

  if [ "$status" == "200" ]; then
    echo "✅ $name: UP"
  else
    echo "❌ $name: DOWN (HTTP $status)"
  fi
done
```

### collect-metrics.sh

```bash
#!/bin/bash

OUTPUT="metrics-$(date +%Y%m%d-%H%M%S).txt"

echo "Collecting metrics to $OUTPUT..."

{
  echo "=== JVM Memory ==="
  curl -s http://localhost:8082/actuator/metrics/jvm.memory.used | jq
  curl -s http://localhost:8082/actuator/metrics/jvm.memory.max | jq

  echo ""
  echo "=== GC Metrics ==="
  curl -s http://localhost:8082/actuator/metrics/jvm.gc.pause | jq

  echo ""
  echo "=== Business Metrics ==="
  curl -s http://localhost:8082/actuator/metrics/ledger.journal.entries.total | jq

  echo ""
  echo "=== HikariCP ==="
  curl -s http://localhost:8082/actuator/metrics/hikaricp.connections.active | jq
  curl -s http://localhost:8082/actuator/metrics/hikaricp.connections | jq

} > "$OUTPUT"

echo "Done! Metrics saved to $OUTPUT"
```

### cleanup.sh

```bash
#!/bin/bash

echo "⚠️  ВНИМАНИЕ: Удаление всех данных!"
read -p "Продолжить? (yes/no): " confirm

if [ "$confirm" != "yes" ]; then
  echo "Отменено"
  exit 0
fi

echo "Deleting namespace..."
kubectl delete namespace ledger-platform

echo "Waiting for deletion..."
kubectl wait --for=delete namespace/ledger-platform --timeout=60s

echo "Cleaning up PVCs..."
kubectl get pvc --all-namespaces | grep ledger | awk '{print $1" "$2}' | \
  while read ns pvc; do
    kubectl delete pvc "$pvc" -n "$ns"
  done

echo "✅ Cleanup complete!"
```

---

## Заключение

### Основные Принципы Debugging

1. **Логи** - первый источник информации
2. **Метрики** - показывают тренды и аномалии
3. **Health checks** - быстрая проверка статуса
4. **Describe resources** - детали о проблемах Kubernetes
5. **Exec в контейнер** - для глубокой диагностики

### Когда Обращаться за Помощью

- ✅ Собрали логи
- ✅ Проверили метрики
- ✅ Попробовали решения из FAQ
- ✅ Изолировали проблему (какой именно компонент)
- ✅ Можете воспроизвести проблему

### Полезные Ресурсы

**Официальная документация:**
- Kubernetes: https://kubernetes.io/docs/
- Spring Boot: https://docs.spring.io/spring-boot/
- Kafka: https://kafka.apache.org/documentation/
- PostgreSQL: https://www.postgresql.org/docs/

**Troubleshooting Guides:**
- Kafka Debugging: https://kafka.apache.org/documentation/#troubleshooting
- PostgreSQL FAQ: https://wiki.postgresql.org/wiki/FAQ
- Kubernetes Debugging: https://kubernetes.io/docs/tasks/debug/

---

**[← Предыдущая: Мониторинг](./05_MONITORING_AND_OPTIMIZATION.md)**

**[↑ Вернуться к оглавлению](./COMPLETE_GUIDE_INDEX.md)**

---

**🎉 Поздравляем! Вы завершили изучение всех 6 частей документации!**

Теперь вы знаете:
- ✅ Как установить и запустить приложение
- ✅ Архитектуру и компоненты системы
- ✅ Как работает SAGA паттерн и бизнес-логика
- ✅ Как тестировать приложение
- ✅ Как мониторить и оптимизировать
- ✅ Как решать проблемы

**Следующие шаги:**
1. Практикуйтесь с реальными задачами
2. Экспериментируйте с нагрузочными тестами
3. Оптимизируйте производительность
4. Создайте собственные feature используя эти паттерны

Удачи! 🚀